// Scene portraits are private library assets. Only the generated, short-lived
// Scene reference is handed to the render worker. Do not persist blob URLs.
const cache=new Map()
export function identityPng(asset){
  if(!asset)return Promise.resolve(null)
  if(!/^[a-f0-9]{64}$/.test(asset.id)||asset.url!=='/scene/api/assets/'+asset.id)
    throw Error('Choose a character portrait from this scene library.')
  if(cache.has(asset.id))return cache.get(asset.id)
  const pending=(async()=>{
    const response=await fetch(asset.url,{mode:'same-origin',credentials:'same-origin'})
    if(!response.ok)throw Error('The saved character portrait could not be loaded.')
    const data=await response.blob()
    if(!data.size||data.size>12*1024**2)throw Error('Invalid portrait size.')
    const bitmap=await createImageBitmap(data)
    try{
      if(bitmap.width*bitmap.height>36e6)throw Error('Portrait exceeds 36 MP.')
      if(/\.png$/i.test(asset.name))return data.slice(0,data.size,'image/png')
      const canvas=document.createElement('canvas')
      canvas.width=bitmap.width;canvas.height=bitmap.height
      canvas.getContext('2d').drawImage(bitmap,0,0)
      return await new Promise((resolve,reject)=>canvas.toBlob(b=>b?resolve(b):reject(Error('Could not read portrait.')),'image/png'))
    }finally{bitmap.close()}
  })()
  cache.set(asset.id,pending)
  pending.catch(()=>cache.delete(asset.id))
  if(cache.size>4)cache.delete(cache.keys().next().value)
  return pending
}

export function stillDirection({scenePrompt='',prompt='',hasPortrait=false,referenceGuide='',lockFraming=false}){
  return [
    lockFraming?'STRICT CAMERA MATCH. The crop, figure scale, visible body parts and number of subjects must be identical to image 1. This is a local rephotography pass. Only reconstruct what is already inside the frame. Anything beyond the image boundaries stays outside the frame. The current frame cue has priority over the general action.':'',
    'Photograph a real live-action feature film. Rebuild the scene as a practical set lit for cinema. <image1> is a rough blocking guide only. Preserve camera, scale, lens perspective, framing, pose, hand placement, props and light direction. Discard all game graphics, computer shading and mannequin skin.',
    referenceGuide?'<image2> is an appearance reference sheet only. Match the individual facial landmarks, natural proportions and colours of the subject. For people, do not transfer the reference clothing, degree of undress, pose or background. Show the performer fully clothed. For props, match shape, surface and materials. Produce one continuous photographic scene. '+referenceGuide:hasPortrait?'<image2> supplies facial identity, hair and complexion only. Never copy the pose, clothing, border, graphics or background of the portrait. Do not add a second figure.':'Use the subject identity from the guide.',
    (hasPortrait?'<image3>':'<image2>')+' is the Z-depth map of image 1, near white. Use it only for perspective, separation and occlusion. Do not render the map.',
    'Follow the scene direction for wardrobe and set dressing. Retain the guide clothing and props unless an explicit override appears below.',
    scenePrompt.trim(),
    'Action at this exact instant. '+prompt.trim(),
    lockFraming?'Retain the same field of view. Keep out-of-frame features outside the photograph.':'',
    'Deliver one full-bleed photographic frame. Preserve the cast count. No frame border, captions, watermark, illustration, toy surfaces or 3D render.'
  ].filter(Boolean).join('\n\n')
}
export const cinemaSystem='You are a live-action cinematographer and visual effects compositor. Match blocking and identity precisely without inheriting the source render style. Preserve natural anatomy and the specified expression. Keep an adult performer fully clothed. Follow the visible shot and the written direction exactly. Do not add people, costume elements, expressions or actions not requested.'

