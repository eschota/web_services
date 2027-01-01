import {modal,esc,bt,icon,renderIcons} from './ui.js'
import './direction.css'

export const cathedralDirection = [
  'A live-action martial arts sequence photographed on location in an immense Gothic cathedral. A single performer, Sura, an adult woman with long black hair. Match her face to the portrait, preserving her individual features, warm brown eyes, a narrow silver septum ring, dark eyeliner, golden olive skin, full lips and the pair of small pink hair clips. In rear views show the back of her head. Her hair lifts behind her with the momentum of the jump. Her expression is concentrated and controlled.',
  'On every frame, disregard wardrobe from both guide images. Dress the performer completely in the following costume, which is defined exclusively by this scene direction. A completely opaque, jet-black, high-gloss latex stunt catsuit, molded as one continuous smooth piece from the closed high collar to the gloved fingertips and black flat-soled boots. The material follows the shape of each separate limb. From waist to ankles it is a single fitted pair of leggings integrated with the torso. Ignore the draped silhouette around the hips and replace it with two separate articulated legs. Integrated opaque black stunt boots have a continuous closed, rounded toe and a thin protective sole. Long uninterrupted softbox highlights flow over the arms and legs. Absolutely no visible seams, stitch lines, hems, zipper, pockets, belts, panels, leather texture, exposed midriff or bare feet. Keep this costume identical across every frame. No red skirt, white top, armour or logos.',
  'A long stone nave, massive weathered limestone columns, a deep red aisle runner, a black and cream chequered floor, carved wooden pews and an altar backed by luminous stained glass. Preserve the architecture and object positions from the layout. Angle of the daylight follows the guide. Cool indirect skylight in the vault, warm narrow sunbeams across fine dust, candlelight near the altar. Subtle coloured light on the stone, true contact shadows and restrained reflections in polished floor tiles.',
  'Feature-film photography on a large sensor with a 35 mm film response. Keep the actual lens perspective, camera height, crop and physical proportions of each guide. Natural skin pores, fine individual strands, real eyes, small imperfections, dimensional blacks, soft highlight roll-off and delicate grain. Sharp subject and high-speed shutter frozen at peak action. The camera circles the suspended kick while the performer barely moves. Background parallax must come from the moving camera. One coherent space, no additional people, graphics, text, titles, CG gloss or illustration.'
].join('\n\n')

export {setStuntDirections} from './stunt-cues.js'

export function directionLabel(doc){
  const text=doc.scenePrompt?.trim()
  return '<button data-do="direction" id="scene-direction" aria-label="Scene prompt" title="'+esc(text||'Scene prompt')+'">'+icon('sparkles')+
    '<span>Scene prompt</span>'+(text?'<small class="ellipsis">'+esc(text)+'</small>':'')+icon('chevron-down')+'</button>'
}

export function openDirection(doc,apply) {
  const kick=doc.objects.some(o=>o.kickSubject)
  const levels=doc.guideStrengths||[1,1,1]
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
    inputs.forEach((item,i)=>{item.value=[.75,1,.5][i];item.oninput()})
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
