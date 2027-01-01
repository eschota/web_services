// Keep variants scoped to one pose, view and set of reference images.
// Edits to the shot prompt and seed are the differences a user can audition.
export function sameShot(a,b){
  if(!a||!b)return false
  const {seed:oldSeed,...left}=a
  const {seed:newSeed,...right}=b
  return JSON.stringify(left)===JSON.stringify(right)
}
export function rememberStill(key) {
  if(!key?.frame||key.state!=='completed'||!key.url||!key.digest)return
  const list=key.variants??=[]
  const existing=list.find(item=>item.url===key.url||item.digest===key.digest)
  if(existing){
    Object.assign(existing,{url:key.url,state:'completed',taskId:null})
    delete existing.farm
    return
  }
  const {url,digest,seed,prompt}=key
  list.push({url,digest,seed,prompt,state:'completed',label:'Take '+(list.length+1)})
  if(list.length>8)list.shift()
}
export function useStill(key,index) {
  const choice=key?.variants?.[index]
  if(!choice?.url||!choice.digest||key.state!=='completed'||choice.url===key.url)return false
  const {prompt,seed,url,digest}=choice
  Object.assign(key,{prompt,seed,url,digest,previousUrl:key.url,queuedPrompt:prompt.trim(),
    state:'completed',sourceTaskId:choice.sourceTaskId,updatedAt:Date.now(),error:'',taskId:null})
  delete key.taskSceneId
  delete key.farm
  return true
}

// A saved shot can contain several independent farm receipts. Never resubmit
// them on open. Live edits discard references to outdated camera views.
export function watchVariants({status,changed,delay=2500}){
  let timer,round=0,session
  function attach(doc){
    clearTimeout(timer)
    const token=session={}
    if(!doc)return
    const eligible=()=>doc.aiKeys.flatMap(key=>(key.variants||[])
      .filter(v=>v.taskId&&v.taskId!==key.taskId&&!v.url&&['pending','rendering'].includes(v.state))
      .map(item=>({key,item})))
    const tick=async()=>{
      if(session!==token)return
      const pending=eligible()
      if(!pending.length)return
      const {key,item}=pending[round++%pending.length]
      const id=item.taskId
      try{
        const result=await status(id)
        if(session!==token)return
        if(doc.aiKeys.includes(key)&&key.variants?.includes(item)&&item.taskId===id){
          const old=JSON.stringify(item)
          item.state=result.state
          item.farm=result.farm
          if(result.state==='completed'||result.state==='error'){
            item.taskId=null
            item.url=result.url||''
            item.error=result.error||''
          }
          if(JSON.stringify(item)!==old)changed(key)
        }
      }catch{/* A transient network error leaves this receipt available. */}
      if(session===token&&eligible().length)timer=setTimeout(tick,delay)
    }
    if(eligible().length)timer=setTimeout(tick,Math.min(800,delay))
  }
  return {attach}
}
