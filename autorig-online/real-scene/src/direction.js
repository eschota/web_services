import {inputOptions} from './frame-inputs.js'
import {modal,esc,bt,icon,renderIcons} from './ui.js'
import './direction.css'

export const cathedralDirection = [
  'At dawn, the last bell fades inside an empty Gothic cathedral. Somewhere beyond the altar a latch clicks. Sura knows she has been followed. She is the only person in the nave. Her attention stays fixed on the unseen threat.',
  'Replace the rehearsal clothes with a fully opaque jet-black latex stunt suit, seamless from the closed high collar through the smooth sleeves and fitted gloves. Continuous glossy highlights, no stitching or zippers.',
  'A stained-glass window casts cold light across her face. A fine amber rim separates black hair from weathered stone. Candles glint in tarnished brass. Dust hangs above the dark red aisle runner. Restrained contrast, soft halation, natural skin texture.'
].join('\n\n')

export {setStuntDirections} from './stunt-cues.js'

export function directionLabel(doc){
  const text=doc.scenePrompt?.trim()
  return '<button data-do="direction" id="scene-direction" aria-label="Scene prompt" title="'+esc(text||'Scene prompt')+'">'+icon('sparkles')+
    '<span>Scene prompt</span>'+(text?'<small class="ellipsis">'+esc(text)+'</small>':'')+icon('chevron-down')+'</button>'
}

export function openDirection(doc,apply) {
  const kick=doc.objects.some(o=>o.kickSubject)
  const levels=inputOptions(doc,-1).guideStrengths
  const sliders=['3D layout','Photo','Depth'].map((name,i)=>
    '<label>'+name+'<input type="range" name="level'+i+'" min="0" max="1" step=".05" value="'+levels[i]+'" aria-label="'+name+' strength"><output>'+Number(levels[i]).toFixed(2)+'</output></label>'
  ).join('')
  const dialog=modal('Scene prompt',
    '<form id="direction-form">'+
    '<div class="direction-row"><label for="scene-story">Shared direction</label>'+(kick?'<button type="button" id="stunt-look">'+icon('film')+'Cathedral · seamless latex</button>':'')+'</div>'+
    '<textarea id="scene-story" aria-label="Shared scene prompt" rows="11" maxlength="3600" placeholder="Describe the setting, cast, wardrobe, light and camera style for all shots…"></textarea>'+
    '<div class="guide-strengths">'+sliders+'</div>'+
    '<div class="hint" id="direction-info"></div>'+
    '<div class="dialog-actions">'+bt('close',null,'Cancel','Cancel')+'<span class="spacer"></span>'+
    '<button class="primary" type="submit" value="apply">Apply to scene</button></div></form>')
  const form=dialog.querySelector('form'), story=form.querySelector('textarea')
  const info=form.querySelector('#direction-info')
  const inputs=[...form.querySelectorAll('input[type=range]')]
  for(const item of inputs)item.oninput=()=>{item.nextElementSibling.value=Number(item.value).toFixed(2)}
  let preset=false
  const count=doc.aiKeys?.filter(k=>k.prompt?.trim()).length||0
  info.textContent=count?'Shared by '+count+' prompted keys. Reference photos are set on each object.':'Set reference photos on the character or model in Inspector.'
  story.value=doc.scenePrompt||''
  if(kick)form.querySelector('#stunt-look').onclick=()=>{
    story.value=cathedralDirection
    inputs.forEach((item,i)=>{item.value=[1,1,.8][i];item.oninput()})
    preset=true
    info.textContent='Applies to still images only. Review each key before rendering video. The GLB stays unchanged.'
  }
  form.onsubmit=async e=>{
    e.preventDefault()
    if(form.dataset.busy)return
    form.dataset.busy='1'
    try{
      await apply({scenePrompt:story.value.trim(),preset,guideStrengths:inputs.map(el=>Number(el.value))})
      dialog.close()
    }catch(error){info.textContent=error.message}
    finally{delete form.dataset.busy}
  }
}
