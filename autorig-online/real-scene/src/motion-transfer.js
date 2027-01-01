import { createBrowserWriter } from './record.js'
import { sendBlockingToNodes } from './sendToNodes.js'
import { $, modal, esc, notify } from './ui.js'

const prayerPrompt = 'A photorealistic continuous shot of an adult woman with long black hair and two pink clips standing at the altar of a Gothic cathedral, wearing a white blouse and a dark pencil skirt. She lowers herself onto both knees, gently joins her palms and bows her head in prayer. Follow the original camera tilt, the low dolly move and the gradual optical zoom. Keep her face, clothing, candle positions and stained glass consistent. Natural skin, soft light through dust, realistic hands.'

async function capture(engine,doc,start,end,count,signal,onProgress){
  const width=960,height=540,frame=doc.frame,pass=engine.pass
  const writer=await createBrowserWriter({format:'mp4',width,height,fps:24,start:1,end:count,sceneName:doc.name})
  if(!writer)throw Error('This browser cannot encode H.264. Use Record and the server encoder.')
  let ready=false
  try{
    engine.setPass('beauty')
    await engine.begin(width,height)
    const canvas=engine.renderer.domElement
    let image
    for(let i=0;i<count;i++){
      signal.throwIfAborted()
      doc.frame=Math.min(end,Math.round(start+(end-start)*i/(count-1)))
      engine.evaluate()
      engine.draw()
      if(!i)image=await new Promise(done=>canvas.toBlob(done,'image/png'))
      await writer.write(canvas,i+1,signal)
      if(i%5===0){onProgress(i+1);await new Promise(done=>setTimeout(done,0))}
    }
    const result=await writer.finish()
    ready=true
    try{return {image,video:await (await fetch(result.url)).blob()}}
    finally{URL.revokeObjectURL(result.url)}
  }finally{
    if(!ready)writer.cancel()
    doc.frame=frame
    engine.setPass(pass)
    engine.finish()
  }
}

export function showMotionTransfer(engine,doc,toggle){
  const suggested=doc.name.startsWith('Cathedral Prayer')?prayerPrompt:'A photorealistic continuous shot. Follow the supplied blocking, exact body action, camera path and timing. Preserve the identity, outfit, and lighting from the keyframe.'
  const dialog=modal('Motion transfer to Nodes',
    '<form id="transfer-form"><div class="line"><label>First frame<input name="start" type="number" min="1" max="'+doc.end+'" value="1" required></label>'+
    '<label>Last frame<input name="end" type="number" min="1" max="'+doc.end+'" value="'+Math.min(doc.end,Math.floor(16*doc.fps))+'" required></label>'+
    '<label>Guide<select name="guide"><option value="depth">Depth</option><option value="pose">Pose</option><option value="canny">Canny</option></select></label></div>'+
    '<label>Scene and action<textarea name="prompt" rows="5" maxlength="4000">'+esc(suggested)+'</textarea></label>'+
    '<label>Optional reference image<input type="file" name="reference" accept="image/png,image/jpeg,image/webp"></label>'+
    '<label class="photo-toggle"><input type="checkbox" checked name="photo"> Create a photoreal keyframe with Qwen Image</label>'+
    '<div class="hint" id="render-spec"></div><progress hidden id="transfer-progress"></progress>'+
    '<div class="dialog-actions"><button type="button" id="cancel-transfer">Cancel</button><button class="primary" type="submit">Open graph in Nodes</button></div></form>')
  const form=$('#transfer-form')
  const c=form.elements
  const message=$('#render-spec')
  let controller
  let controls=null
  fetch('/scene/api/capabilities').then(r=>r.ok?r.json():Promise.reject()).then(({controls:available})=>{
    if(!dialog.open||!form.isConnected)return
    controls=available
    for(const option of c.guide.options)option.disabled=!controls.includes(option.value)
    if(controls.length&&!controls.includes(c.guide.value))c.guide.value=controls[0]
    read()
  }).catch(()=>{controls=[];read()})
  function read(){
    const start=Number(c.start.value),end=Number(c.end.value)
    const span=(end-start+1)/doc.fps
    const count=Math.max(9,Math.min(393,Math.round(span*3)*8+1))
    const ok=end>=start && span<=16.34 && !!controls?.includes(c.guide.value)
    message.textContent=ok?count+' guide frames · 24 fps · 960 × 540. Start the render in Nodes. Inputs expire in 6 hours.':'Choose a range of up to 16.3 seconds.'
    if(!controls)message.textContent='Checking available render workers…'
    else if(!controls.length)message.textContent='No motion transfer worker is online. Use Nodes → Keyframes to Nodes for this take.'
    form.querySelector('[type=submit]').disabled=!ok
    return {start,end,count,ok}
  }
  read()
  form.oninput=read
  $('#cancel-transfer').onclick=()=>{if(controller)controller.abort();else dialog.close()}
  dialog.oncancel=event=>{if(controller){event.preventDefault();controller.abort()}}
  dialog.addEventListener('close',()=>{controller?.abort();dialog.oncancel=null},{once:true})
  form.onsubmit=async event=>{
    event.preventDefault()
    const {start,end,count,ok}=read()
    if(!ok||controller)return
    controller=new AbortController()
    const progress=$('#transfer-progress')
    progress.hidden=false
    progress.max=count
    toggle(true)
    try{
      const render=capture(engine,doc,start,end,count,controller.signal,n=>{progress.value=n})
      const reference=c.reference.files[0]
      const image=reference?pngFromFile(reference):render.then(result=>result.image)
      await sendBlockingToNodes({image,video:render.then(result=>result.video),channel:c.guide.value,prompt:c.prompt.value,photo:c.photo.checked,frameCount:count,filename:doc.name+'.mp4'})
      dialog.close()
      notify('Blocking opened in Nodes')
    }catch(error){
      controller.abort()
      message.textContent=error.name==='AbortError'?'Capture cancelled':error.message
    }finally{
      progress.hidden=true
      controller=null
      toggle(false)
    }
  }
}
async function pngFromFile(file){
  const image=await createImageBitmap(file)
  const canvas=document.createElement('canvas')
  canvas.width=960
  canvas.height=540
  const scale=Math.max(canvas.width/image.width,canvas.height/image.height)
  canvas.getContext('2d').drawImage(image,(canvas.width-image.width*scale)/2,(canvas.height-image.height*scale)/2,image.width*scale,image.height*scale)
  image.close()
  return new Promise(done=>canvas.toBlob(done,'image/png'))
}
