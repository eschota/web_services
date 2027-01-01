import {inputOptions} from './frame-inputs.js'
import {bt,esc,modal} from './ui.js'

export function editKey(key,doc,save){
  const options=inputOptions(doc,key.frame)
  const levels=options.guideStrengths
  const rows=['3D layout','Photo','Depth'].map((name,i)=>
    '<label>'+name+'<input type="range" name="level'+i+'" min="0" max="1" step=".05" value="'+levels[i]+'" aria-label="'+name+' strength"><output>'+Number(levels[i]).toFixed(2)+'</output></label>'
  ).join('')
  const dlg=modal('Keyframe '+key.frame,
    '<form id="shot-edit"><label>Shot direction<textarea name="cue" aria-label="Shot direction" rows="6" required maxlength="4000">'+esc(key.prompt)+'</textarea></label>'+
    '<label class="shot-lock"><input type="checkbox" name="framing" '+(key.lockFraming?'checked':'')+'>Lock the guide framing</label>'+
    '<label class="shot-lock"><input type="checkbox" name="custom" '+(key.guideStrengths?'checked':'')+'>Override scene strengths for this frame</label>'+
    '<div class="guide-strengths">'+rows+'</div>'+
    '<div class="shot-seed"><label>Seed <input type="number" aria-label="Image seed" name="seed" min="0" step="1" max="9007199254740991" value="'+Number(key.seed||0)+'"></label><span>Applies only to this image</span></div>'+
    '<div class="dialog-actions">'+bt('close',null,'Cancel','Cancel')+'<button type="submit" class="primary">Apply keyframe</button></div></form>')
  const form=dlg.querySelector('form')
  const sliders=[...form.querySelectorAll('input[type=range]')]
  sliders[0].parentElement.hidden=!options.rgb
  sliders[2].parentElement.hidden=!options.depth
  function show(){form.querySelector('.guide-strengths').hidden=!form.elements.custom.checked}
  for(const slider of sliders)slider.oninput=()=>{slider.nextElementSibling.value=Number(slider.value).toFixed(2)}
  form.elements.custom.onchange=show
  show()
  form.onsubmit=e=>{
    e.preventDefault()
    const prompt=form.elements.cue.value.trim()
    if(!prompt)return
    save({prompt,seed:Number(form.elements.seed.value),lockFraming:form.elements.framing.checked,
          inputs:{...key.inputs,depthStrength:form.elements.custom.checked?Number(sliders[2].value):key.guideStrengths?undefined:key.inputs?.depthStrength},inputVersion:2,
          guideStrengths:form.elements.custom.checked?sliders.map(s=>Number(s.value)):undefined})
    dlg.close()
  }
}
