import {inputOptions,guideFrame,draftSize} from './frame-inputs.js'
import {approvedTake,approved} from './approvals.js'
import {frameReferences,frameContext} from './frame-context.js'
import {sendShotsToNodes} from './sendToNodes.js'
import {$,modal,esc,notify} from './ui.js'
import {listTracks} from './project.js'

const cathedral=[
  'The woman gently sinks onto both knees, joins her palms, closes her eyes and bows her head in silent prayer. The camera tilts down, following her face. One continuous take.',
  'The kneeling woman holds her pose. The camera glides down smoothly to floor level, looking up towards her face. Candle flames and dust move subtly. No cuts.',
  'The kneeling woman remains still in prayer. Smooth optical zoom from a wide-angle lens to an extreme close-up, precise focus on her eyes. Keep the same face and outfit. No cuts.'
].join('\n')

async function renderStills(stage,doc,frames,photo,onProgress){
  const current=doc.frame
  const pass=stage.pass
  const stills=[]
  try{
    stage.setPass('beauty')
    await stage.begin(draftSize.guideWidth,draftSize.guideHeight)
    for(const f of frames){
      doc.frame=f
      stage.setPass('beauty')
      stage.evaluate()
      stage.draw()
      const options=inputOptions(doc,f)
      const color=guideFrame(stage.renderer.domElement,photo?options.blur:0)
      const blob=await new Promise(done=>color.toBlob(done,'image/png'))
      if(!blob)throw Error('Unable to render frame '+f)
      let depth
      if(photo&&options.depth){
        stage.setPass('depth')
        stage.draw()
        depth=await new Promise(done=>stage.renderer.domElement.toBlob(done,'image/png'))
        if(!depth)throw Error('Unable to capture depth for frame '+f)
      }
      const resolved=photo?await frameReferences(doc,f):frameContext(doc,f)
      stills.push({rgb:blob,depth,...resolved})
      onProgress(f)
    }
    return stills
  }finally{
    doc.frame=current
    stage.setPass(pass)
    stage.finish()
  }
}

export function showKeyframes(stage,doc,toggle){
  if(stage.poseOnly()){notify('Select a complete outfit before exporting a rendered guide.');return}
  const steps=[...new Set([1,...listTracks(doc).flatMap(t=>t.keys.map(k=>k.frame)).filter(n=>n>1&&n<doc.end),doc.end])].sort((a,b)=>a-b)
  const prepared=(doc.aiKeys||[]).filter(k=>k.prompt?.trim()&&k.frame<=doc.end).sort((a,b)=>a.frame-b.frame)
  const candidates=prepared.length?prepared.map(k=>k.frame):steps
  const frames=candidates.length>12?Array.from({length:12},(_,i)=>candidates[Math.round(i*(candidates.length-1)/11)]):candidates
  const prompt=prepared.length>=2?frames.slice(0,-1).map(f=>{
    const key=prepared.find(k=>k.frame===f)
    return (key?.videoPrompt||key?.prompt||'Continuous motion').replace(/\s+/g,' ')
  }).join('\n'):doc.name.startsWith('Cathedral Prayer')?cathedral:
    'Follow the scene blocking continuously from the first to the last frame. Preserve the same subject, clothes, lighting and camera movement.'
  const dialog=modal('Keyframes to Nodes',
    '<form id="transfer-form"><label>Keyframes · 1 to 12<input name="frames" required value="'+frames.join(', ')+'"></label>'+
    '<label '+(approvedTake(doc)?'':'hidden')+'>Shot directions · one line per interval<textarea name="prompt" rows="7" maxlength="6000">'+esc(prompt)+'</textarea></label>'+
    '<label class="photo-toggle"><input type="checkbox" checked name="photo">Qwen Image · ¼ preview</label>'+
    '<div id="graph-message" class="hint">'+(approvedTake(doc)?'MiniMax H3 uses approved first and last frames.':'Still images only. Approve all key images before video.')+' Inputs expire in 6 hours.</div>'+
    '<div class="dialog-actions"><button type="button" data-do="close">Cancel</button><button class="primary" type="submit">Open graph in Nodes</button></div></form>')
  const form=$('#transfer-form')
  const message=$('#graph-message')
  form.onsubmit=async event=>{
    event.preventDefault()
    const frames=form.elements.frames.value.split(/[,\s]+/).filter(Boolean).map(Number)
    if(frames.length<1||frames.length>12||frames.some((f,i)=>!Number.isInteger(f)||f<1||f>doc.end||(i&&f<=frames[i-1]))){
      message.textContent='Choose 1–12 frames in ascending order from 1 to '+doc.end+'.'
      return
    }
    if(approvedTake(doc)&&frames.some((f,i)=>i>0&&(f-frames[i-1])/doc.fps>15.08)){
      message.textContent='Each shot can be up to 15 seconds. Add a keyframe between longer shots.'
      return
    }
    toggle(true)
    const button=form.querySelector('[type=submit]')
    button.disabled=true
    try{
      const stills=renderStills(stage,doc,frames,form.elements.photo.checked,f=>message.textContent='Rendered frame '+f)
      const name=doc.name+' · '+frames.join('–')
      await sendShotsToNodes({frames:stills,approvedForVideo:approvedTake(doc)&&frames.every(f=>approved(prepared.find(k=>k.frame===f))),scenePrompt:doc.scenePrompt,stillPrompts:frames.map(f=>prepared.find(k=>k.frame===f)?.prompt||''),times:frames.map(n=>(n-1)/doc.fps),prompt:form.elements.prompt.value,filename:name,photo:form.elements.photo.checked})
      dialog.close()
      notify('Shot graph ready in Nodes')
    }catch(error){message.textContent=error.message}
    finally{toggle(false);button.disabled=false}
  }
}
