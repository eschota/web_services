import {boot} from './editor.js'

boot().catch(error=>{
  console.error(error)
  const status=document.getElementById('load')
  status.hidden=false
  status.textContent='Real Scene · '+error.message
})
