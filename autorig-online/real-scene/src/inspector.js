import { bt, icon, esc, field, group, number, range, select, toggle, vec, itemIcon } from './ui.js'
import { sample, getKeys } from './project.js'

export const wardrobeOptions={
    top:[['office','White blouse'],['skirt','Tank top'],['swimsuit','Swim top']],
    bottom:[['office','Pencil skirt'],['skirt','Pleated skirt'],['swimsuit','Swim bottoms']],
    hairStyle:[['waves','Long waves'],['pony','Ponytail'],['bob','Bob']],
    accessory:[['clips','Hair clips'],['wrap','Satin hair wrap'],['cuff','Rose cuff']]
  }
export const wardrobeSlots=['top','bottom','hairStyle','accessory']
export const layersKey=slot=>slot==='hairStyle'?'hairLayers':slot+'Layers'
export function layersFor(obj,slot){
  if(obj[layersKey(slot)])return obj[layersKey(slot)]
  if(slot==='accessory')return obj.hairStyle==='waves'?['clips']:obj.hairStyle==='pony'?['wrap','cuff']:[]
  return [obj[slot]].filter(x=>x&&x!=='base'&&x!=='none')
}
export function wardrobe(obj,slot='top') {
  function swatch(key,name,label,placeholder){
    const src='/scene/sura/'+(key==='hairStyle'?'':key+'-')+name+'.webp'
    const layers=layersFor(obj,key)
    const active=layers.includes(name)
    return '<button data-do="style:'+key+':'+name+'" aria-label="'+esc(label)+'" aria-pressed="'+active+'" class="'+(active?'on':'')+'">'+
      '<img src="'+src+'" alt="" draggable="false" onerror="this.hidden=true;this.nextElementSibling.style.display=\'block\'">'+
      '<span style="display:none">'+icon(placeholder)+'</span></button>'
  }
  return wardrobeOptions[slot].map(([id,label])=>swatch(slot,id,label,slot==='hairStyle'?'scissors':'shirt')).join('')+
    '<button data-do="style:'+slot+':remove" aria-label="Remove outer layer">'+icon('minus')+'</button>'
}
function wornItems(o){
  const names=['Tops','Bottoms','Hairstyles','Hair accessories']
  const glyphs=['shirt','layers','scissors','component']
  const tiles=wardrobeSlots.map((slot,i)=>{
    const item=layersFor(o,slot).at(-1)
    const name=wardrobeOptions[slot].find(x=>x[0]===item)?.[1]||names[i]
    const url='/scene/sura/'+(slot==='hairStyle'?'':slot+'-')+item+'.webp'
    return '<div class="worn-tile"><button data-do="outfitSlot:'+slot+'" title="'+names[i]+'" aria-label="Choose '+names[i].toLowerCase()+'">'+
      (item?'<img src="'+esc(url)+'" alt="">':icon(glyphs[i]))+'</button>'+
      (item?bt('style:'+slot+':'+item,'x','Remove '+name.toLowerCase(),'','worn-clear'):'')+'</div>'
  })
  return '<div class="worn-items">'+tiles.join('')+'</div>'
}
export function inspector(doc,obj,state,live) {
  const f=doc.frame
  const value=key=>sample(obj,key,f)
  const keyButton=prop=>bt('key:'+prop,'diamond','Add or update '+prop+' key','',getKeys(obj,prop).some(k=>k.frame===f)?'keyed':'')
  if(state.tab==='light') {
    const options=doc.lighting
    const settings=state.bakeOptions
    return group('Studio lighting',
      range('lighting.exposure','Exposure',options.exposure,.15,3,.01)+
      range('lighting.fog','Fog density',options.fog,0,.12,.001)+
      range('lighting.shafts','Light shafts',options.shafts,0,3,.01)+
      range('lighting.bloom','Bloom',options.bloom,0,1,.01)+
      toggle('lighting.shadows',options.shadows,'Shadows'),bt('resetLight','rotate-ccw','Reset lighting'))+
      group('Lightmap generator',
        field('Resolution',select('bake.resolution',[128,256,512,1024,2048].map(n=>[n,n+' px']),settings.resolution))+
        field('Samples',number('bake.samples',settings.samples,1,1,64))+
        field('Intensity',number('bake.intensity',settings.intensity,.1,0,10))+
        toggle('bake.bounces',settings.bounces,'Indirect bounce')+
        toggle('bake.direct',settings.direct,'Bake direct light')+
        '<div id="bakeInfo" class="hint">'+(doc.bake?doc.bake.resolution+' px · '+doc.bake.covered.toLocaleString()+' texels':live.staticRoots().length+' static objects')+'</div>'+
        (state.baking?'<progress id="bakeprogress" max="1" value="0"></progress>'+bt('cancelBake','x','Cancel bake','Cancel','soft full'):
          bt('bake','zap','Generate lightmaps','Bake lightmaps','soft full')+
          (doc.bake?bt('clearBake','rotate-ccw','Restore original maps','Clear bake','full'):'')))
  }
  if(!obj)return ''
  let content='<div class="subject">'+icon(itemIcon(obj))+'<strong class="ellipsis">'+esc(obj.name)+'</strong><span class="spacer"></span>'+
    bt('rename','pencil','Rename object')+bt('objectMenu','ellipsis','Object menu')+'</div>'
  if(live.findRuntime(obj.id)?.sura)content+=wornItems(obj)
  if(['character','model','cathedral'].includes(obj.kind))content+='<div id="objectPhotos"></div>'
  if(obj.kind==='camera'){
    const lens=value('lens')
    const focus=live.camera.userData.focusDistance || 1
    content+=group('Optics',
      field('Focal length',number('lens',lens,.1,8,600,'mm'))+
      '<input class="lens-range" aria-label="Focal length slider" type="range" data-set="lens" min="8" max="600" step=".1" value="'+lens+'" style="width:100%">'+
      '<div class="preset">'+[24,35,50,85,200].map(n=>bt('lens:'+n,null,n+' mm',String(n),Math.abs(n-lens)<.01?'active':'soft')).join('')+'</div>'+
      field('Aperture',select('aperture',[0,1.4,2,2.8,4,5.6,8,11,16].map(n=>[n,n?'f / '+n:'Off']),obj.aperture??5.6))+
      toggle('autoFocus',!obj.manualFocus,'Auto focus')+
      (obj.manualFocus?field('Focus',number('manualFocus',obj.manualFocus,.01,.01,500,'m')):''),
      (getKeys(obj,'lens').length?bt('clearLens','rotate-ccw','Clear lens keys and keep this focal length'):'')+keyButton('lens'))
    content+=group('Camera transform',vec('position',value('position'),'Position · m')+
      field('Look at',select('follow',[['','Free target'],...doc.objects.filter(o=>o.kind==='character').map(o=>[o.id,o.name+' · Face'])],obj.follow||''))+
      vec('target',value('target'),obj.follow?'Target offset · m':'Target · m')+
      '<div class="hint">Focus distance <span id="focusValue">'+focus.toFixed(2)+'</span> m</div>',
      keyButton('position')+keyButton('target'))
    return content+group('Shot',bt('cameraFromView','camera','Add a camera from this view','Camera from view','soft full')+
      bt('keyCamera','diamond','Key position, target and focal length','Key camera','full'))
  }
  if(obj.kind==='character'){
    const r=live.findRuntime(obj.id)
    const animated=value('clip')
    const actions=[['','Bind pose'],...(r?.sura?[['kick','Running flying kick'],['prayer','Kneel & pray'],['hold','Prayer hold']]:[]),...(r?.actor.clips||[]).map(c=>[c.id,c.name])]
    const motion=select('clip.clip',actions,animated.clip).replace('<select ','<select class="wide" ')
    content+=group('Motion',(r?.sura?'<div class="take-actions">'+bt('kickTake','clapperboard','Flying kick with orbit camera','Flying kick','soft')+bt('prayerTake','church','Animate prayer and camera · 450 frames','Prayer','soft')+'</div>':'')+motion+field('Speed',number('clip.speed',animated.speed,.05,.05,5,'×'))+
      toggle('clip.retarget',animated.retarget,'Retarget')+toggle('clip.loop',animated.loop,'Loop clip')+
      toggle('clip.inPlace',animated.inPlace,'In place')+bt('addClip','upload','Import FBX, GLB or BVH animation','Import motion','soft full'),keyButton('clip'))
    content+='<div id="socket-panel"></div><div id="variant-panel"></div>'
    const bones=[...new Set((r?.actor.bones||[]).map(b=>b.name).filter(Boolean))]
    const choose=select('bone',[['','Choose a joint'],...bones.map(n=>[n,n])],state.bone||'').replace('<select ','<select class="wide" ')
    content+=group('Pose',choose+(state.bone?vec('bone',value('bone/'+state.bone),'Rotation offset · °',1)+bt('resetBone','rotate-ccw','Reset this joint','Reset joint','full'):''),
      state.bone?keyButton('bone/'+state.bone):'')
    content+=group('AutoRig',toggle('skeleton',state.skeleton,'Show skeleton')+
      field('View',select('debug',[['off','Shaded'],['weights','Weights'],['wireframe','Wireframe'],['normals','Normals'],['opaque','Opaque']],state.debug))+
      toggle('hair',obj.hair,'Hair dynamics')+toggle('cloth',obj.cloth,'Cloth dynamics'))
  }
  if(obj.kind==='light')content+=group('Point light',
    field('Color','<input type="color" aria-label="Light color" data-set="color" value="'+obj.color+'">')+
    field('Power',number('intensity',value('intensity'),1,0,50000,'cd'))+
    field('Range',number('distance',obj.distance,.1,0,500,'m'))+toggle('shadow',obj.shadow,'Cast shadows'),keyButton('intensity'))
  const transform=value('transform')
  content+=group('Transform',vec('transform.position',transform.position,'Position · m')+
    vec('transform.rotation',transform.rotation,'Rotation · °',1)+vec('transform.scale',transform.scale,'Scale')+
    (obj.kind==='model'||obj.kind==='cathedral'?toggle('static',obj.static,'Static for baking'):''),
    bt('frame','focus','Frame selection')+keyButton('transform'))
  if(obj.kind==='model')content+='<div id="socket-panel"></div><div id="variant-panel"></div>'
  if(obj.kind==='model'||obj.kind==='cathedral'){
    const materials=state.materials
    if(materials.length){
      const key=String(Math.min(state.material,materials.length-1))
      const mat=materials[+key]
      content+=group('PBR material',
        select('material',materials.map((mat,i)=>[String(i),mat.name||'Material '+(i+1)]),key).replace('<select ','<select class="wide" ')+
        field('Base color','<input type="color" data-set="surface.color" aria-label="Base color" value="#'+mat.color.getHexString()+'">')+
        range('surface.roughness','Roughness',mat.roughness,0,1)+range('surface.metalness','Metallic',mat.metalness,0,1))
    }
  }
  return content
}
