export function approved(key){
  return Boolean(key?.state==='completed'&&key.digest&&key.url&&key.approvedDigest===key.digest&&key.approvedUrl===key.url)
}
export function approvedTake(doc){
  const keys=(doc.aiKeys||[]).filter(k=>k.prompt?.trim()&&k.frame>=1&&k.frame<=doc.end)
  return keys.length>=2&&keys.every(approved)
}
export function clearApproval(doc,key){
  delete key.approvedDigest
  delete key.approvedUrl
  doc.autoVideo=false
}
export function toggleApproval(doc,key){
  if(!key?.digest||!key.url||key.state!=='completed')return
  if(approved(key))clearApproval(doc,key)
  else{key.approvedDigest=key.digest;key.approvedUrl=key.url}
}
export function prepareStillReview(doc){
  doc.autoVideo=false
  for(const clip of doc.aiVideos||[]){
    if(!clip.taskId&&['scheduled','capturing'].includes(clip.state))clip.state='idle'
  }
}

