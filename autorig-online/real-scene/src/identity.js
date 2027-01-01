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

export function stillDirection({scenePrompt='',prompt='',hasDepth=true,rgbEnabled=true,replaceBackground=true,hasPortrait=false,referenceGuide='',lockFraming=false,camera}) {
  const index=rgbEnabled&&hasDepth?3:2
  const lens=Number(camera?.lens)
  const focal=Number.isFinite(lens)&&lens>0?Number(lens.toFixed(1))+' mm ':''
  if(!rgbEnabled)return [
    'A single full-bleed live-action photograph. <image1> is a Z-depth guide only, white near and black far. Follow its '+focal+'framing, subject size, silhouette, occlusion and ground plane. Invent all light, materials, color and architecture from the story. Never show the grayscale map.',
    hasPortrait?'<image2> supplies appearance only. Match the same subject at the angle in the depth map. Ignore reference pose, background, clothes and lighting. '+referenceGuide.replace(/^Image \d+ /,'Image 2 '):'',
    lockFraming?'Use exactly the crop of the depth guide. Keep everything outside its frame out of view.':'',
    prompt.trim(),
    scenePrompt.trim()
  ].filter(Boolean).join('\n')
  return [
    'One live-action film photograph. <image1> fixes the '+focal+'camera crop, pose, light direction, props and subject count. Keep its clothing unless the story specifies a replacement.',
    replaceBackground?'Rebuild the entire location from scratch, edge to edge. Replace the plain staging backdrop and every background surface, including the floor. Photograph a real, deep, detailed environment from the story. Match perspective and ground contact with natural cast shadows. No studio backdrop, copied CG architecture or empty void.':'Preserve the setting and architecture from image 1.',
    hasDepth?'<image2> is the matching Z-depth map of the same shot, near white, for occlusion and separation only.':'',
    hasPortrait?'<image'+index+'> supplies appearance only. Match identity and features to existing subjects. Never copy reference poses, outfits, backgrounds or add figures. '+referenceGuide.replace(/^Image \d+ /,'Image '+index+' '):'',
    lockFraming?'Strict crop. Show only the body parts visible in the first image at their original scale.':'',
    prompt.trim(),
    scenePrompt.trim()
  ].filter(Boolean).join('\n')
}
export const cinemaSystem='You are the cinematographer of a live-action drama. Photograph fully clothed performers on location. The current shot has priority. Preserve subtle human asymmetry, lifelike skin, optical depth and natural exposure. No digital illustration, CG rendering, text or split frames.'
