import express from 'express'
import { randomBytes } from 'node:crypto'
import { mkdir, readdir, rm, stat, writeFile, rename } from 'node:fs/promises'
import path from 'node:path'
import { execFile } from 'node:child_process'
import { promisify } from 'node:util'

const execute=promisify(execFile)
const expiry=6*3600*1000
const valid=/^[a-f0-9]{48}\.(png|mp4)$/
const sessionJobs=new Set()
const fail=(message,status=422)=>Object.assign(new Error(message),{status})

export function installReferences(app,dir){
  const folder=path.join(dir,'.work','scene-renders')
  const ensure=mkdir(folder,{recursive:true})
  async function sweep(){
    await ensure
    let total=0
    for(const name of await readdir(folder)){
      if(!valid.test(name) && !name.endsWith('.tmp'))continue
      const file=path.join(folder,name)
      const info=await stat(file).catch(()=>null)
      if(!info)continue
      if(Date.now()-info.mtimeMs>expiry)await rm(file,{force:true})
      else total+=info.size
    }
    return total
  }
  setInterval(()=>sweep().catch(console.error),600000).unref()
  app.get('/reference/:name',async(req,res)=>{
    const name=req.params.name
    if(!valid.test(name))return res.sendStatus(404)
    const file=path.join(folder,name)
    const info=await stat(file).catch(()=>null)
    if(!info || Date.now()-info.mtimeMs>expiry)return res.sendStatus(404)
    res.set({'Cache-Control':'no-store','X-Robots-Tag':'noindex, nofollow','Content-Security-Policy':"default-src 'none'; sandbox"})
    res.sendFile(file,{dotfiles:'allow'})
  })
  const imageParser=express.raw({type:'image/png',limit:'12mb'})
  const videoParser=express.raw({type:'video/mp4',limit:'100mb'})
  app.post('/api/references',async(req,res,next)=>{
    if(!req.sceneOwner || req.headers['sec-fetch-site']==='cross-site')return res.sendStatus(403)
    if(sessionJobs.has(req.sceneOwner)||sessionJobs.size>=3)return res.status(429).json({error:'Another render is being prepared.'})
    if(!req.is('image/png')&&!req.is('video/mp4'))return res.sendStatus(415)
    sessionJobs.add(req.sceneOwner)
    const release=()=>sessionJobs.delete(req.sceneOwner)
    res.once('close',release)
    try{
      if(await sweep()>4*1024**3)throw fail('Render queue storage is full. Try again later.',503)
      next()
    }catch(error){next(error)}
  },imageParser,videoParser,async(req,res)=>{
    if(!Buffer.isBuffer(req.body)||!req.body.length)throw fail('Empty media input.')
    const token=randomBytes(24).toString('hex')
    const png=req.is('image/png')
    const filename=token+(png?'.png':'.mp4')
    const input=path.join(folder,token+'.in.tmp')
    const output=path.join(folder,token+'.out.tmp')
    const args=['-nostdin','-hide_banner','-loglevel','error','-y','-threads','2','-protocol_whitelist','file,pipe',
      '-f',png?'png_pipe':'mov','-i',input,'-map','0:v:0','-an','-sn','-dn','-map_metadata','-1','-threads','2']
    if(png)args.push('-frames:v','1','-c:v','png','-f','image2','-update','1')
    else args.push('-t','16.4','-vf',"scale='min(1920,iw)':'min(1920,ih)':force_original_aspect_ratio=decrease:force_divisible_by=2,fps=24,tpad=stop_mode=clone:stop_duration=0.042",
      '-c:v','libx264','-crf','16','-preset','veryfast','-pix_fmt','yuv420p','-movflags','+faststart','-f','mp4')
    try{
      await writeFile(input,req.body,{flag:'wx'})
      await execute('ffmpeg',[...args,output],{timeout:100000,windowsHide:true})
      const info=await stat(output)
      if(info.size>(png?12:100)*1024**2)throw fail('Export exceeds the Nodes media limit.',413)
      await rename(output,path.join(folder,filename))
      res.json({url:'https://autorig.online/renderfin/render/real-scene/'+filename,expires:Date.now()+expiry})
    }catch(e){
      if(e.status)throw e
      throw fail('Could not decode this render. Use a PNG or H.264 MP4.')
    }finally{
      await Promise.all([input,output].map(file=>rm(file,{force:true})))
    }
  })
}
