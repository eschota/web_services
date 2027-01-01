import './viewport-variants.css'

export function createViewportVariants({viewport,getDoc,state,choose}){
  const strip=document.createElement('div')
  strip.className='rs-shot-options'
  strip.setAttribute('role','group')
  strip.setAttribute('aria-label','Keyframe variants')
  strip.hidden=true
  viewport.append(strip)
  let stamp='',shownFrame
  strip.addEventListener('pointerdown',event=>event.stopPropagation())
  strip.addEventListener('wheel',event=>event.stopPropagation(),{passive:true})
  strip.addEventListener('click',event=>{
    const item=event.target.closest('button')
    if(item&&shownFrame===Math.round(getDoc().frame))choose(shownFrame,Number(item.dataset.index))
  })
  function update(){
    const doc=getDoc()
    const frame=Math.round(doc?.frame||1)
    const key=doc?.aiKeys?.find(k=>k.frame===frame)
    const options=key?.variants||[]
    strip.hidden=!!(state.playing||state.exporting||state.loading||!key||options.length<2)
    if(strip.hidden)return
    shownFrame=frame
    const next=JSON.stringify([doc.id,frame,options.map(o=>[o.url,o.label,o.state,o.farm?.position,o.farm?.worker])])
    if(stamp!==next){
      stamp=next
      strip.replaceChildren()
      options.forEach((choice,index)=>{
        const button=document.createElement('button')
        const letter=String.fromCharCode(65+index)
        button.type='button'
        button.dataset.index=String(index)
        button.setAttribute('aria-label','Variant '+letter+' · '+choice.label)
        button.title=letter+' · '+choice.label+'\n'+choice.prompt
        const img=document.createElement('img')
        img.alt='';img.draggable=false
        if(choice.url)img.src=choice.url
        else{
          img.hidden=true
          button.disabled=true
          button.title+='\n'+(choice.error||choice.farm?.worker||choice.state)
        }
        const code=document.createElement('b')
        code.textContent=letter
        const name=document.createElement('span')
        name.textContent=choice.url?choice.label:choice.state==='rendering'?'Rendering':choice.state==='error'?'Failed':choice.state==='cancelled'?'Cancelled':'Queue'+(choice.farm?.position?' #'+choice.farm.position:'')
        button.append(img,code,name)
        strip.append(button)
      })
    }
    for(const button of strip.children){
      const selected=!!key.url&&options[Number(button.dataset.index)]?.url===key.url
      button.disabled=!options[Number(button.dataset.index)]?.url||key.state!=='completed'
      if(button.getAttribute('aria-pressed')!==String(selected))button.setAttribute('aria-pressed',String(selected))
    }
  }
  return {update,dispose:()=>strip.remove()}
}
