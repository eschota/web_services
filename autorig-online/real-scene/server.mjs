import express from 'express'
import path from 'node:path'
import { randomBytes, createHash } from 'node:crypto'
import { fileURLToPath } from 'node:url'
import { installStorage } from './server/storage.mjs'
import { installRecording } from './server/record.mjs'
import { installReferences } from './server/references.mjs'

const dir = path.dirname(fileURLToPath(import.meta.url))
const app = express()
app.disable('x-powered-by')
app.use((req,res,next) => {
  res.set('X-Content-Type-Options','nosniff')
  res.set('Referrer-Policy','same-origin')
  const origin = req.headers.origin
  if (origin && !['https://autorig.online','https://www.autorig.online'].includes(origin) && !origin.startsWith('http://localhost:')) {
    return res.sendStatus(403)
  }
  if (req.path === '/' || req.path.startsWith('/api/')) {
    let session = /(?:^|;\s*)scene_session=([0-9a-f]{64})(?:;|$)/.exec(req.headers.cookie || '')?.[1]
    if (!session) {
      session = randomBytes(32).toString('hex')
      res.cookie('scene_session',session,{ secure:true, httpOnly:true, sameSite:'lax', path:'/scene', maxAge:31536000000 })
    }
    req.sceneOwner = createHash('sha256').update(session).digest('hex')
    res.set('Cache-Control','private, no-store')
  }
  next()
})
app.get('/api/version', (req,res) => res.json({build:path.basename(dir)}))
let lastCapabilities
app.get('/api/capabilities', async (req,res) => {
  if (!lastCapabilities || Date.now()-lastCapabilities.checkedAt>30000) {
    try {
      const response=await fetch('http://127.0.0.1:8210/renderfin/api-render',{signal:AbortSignal.timeout(3000)})
      if(!response.ok)throw Error('Service unavailable')
      const {servers}=await response.json()
      const workflows=new Set(servers.filter(s=>s.status==='online').flatMap(s=>s.available_workflows||[]))
      const controls=['depth','pose','canny'].filter(name=>workflows.has('gen_video_ltx23_'+name+'_by_url.json'))
      lastCapabilities={checkedAt:Date.now(),controls}
    }catch{
      return res.status(503).json({error:'Unable to check motion workers.'})
    }
  }
  res.json(lastCapabilities)
})
installRecording(app,dir)
installReferences(app,dir)
installStorage(app,dir)
app.use(express.static(path.join(dir,'dist'),{ etag:true, setHeaders(res,file) {
  if (file.endsWith('.html')) res.set('Cache-Control','private, no-store')
  else if (file.includes('/assets/')) res.set('Cache-Control','public,max-age=31536000,immutable')
  else res.set('Cache-Control','no-cache')
}}))
app.use((error,req,res,next) => {
  if(res.headersSent) return next(error)
  res.status(error.status || 500).json({error:error.status && error.status < 500 ? error.message : 'Unable to complete the request.'})
})
app.listen(8287,'127.0.0.1',()=>console.log('Real Scene listening on 127.0.0.1:8287'))
