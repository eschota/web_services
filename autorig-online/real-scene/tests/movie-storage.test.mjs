import test from 'node:test'
import assert from 'node:assert/strict'
import {once} from 'node:events'
import {mkdir,mkdtemp,rm} from 'node:fs/promises'
import express from 'express'
import path from 'node:path'
import {installStorage} from '../server/storage.mjs'
test('movies stream private MP4 byte ranges only from the current library',async t=>{
 const root=path.resolve('.work')
 await mkdir(root,{recursive:true})
 const temp=await mkdtemp(path.join(root,'test-movie-'))
 const app=express()
 app.use((req,res,next)=>{req.sceneOwner=(req.get('x-test-view')==='other'?'b':'a').repeat(64);next()})
 installStorage(app,temp)
 const srv=app.listen(0,'127.0.0.1')
 await once(srv,'listening')
 t.after(async()=>{
   srv.close()
   assert.equal(path.dirname(temp),root)
   assert.ok(path.basename(temp).startsWith('test-movie-'))
   await rm(temp,{recursive:true,force:true})
 })
 const base='http://127.0.0.1:'+srv.address().port
 const upload=data=>fetch(base+'/api/assets?name=camera.mp4',{method:'POST',body:data,headers:{'content-type':'video/mp4'}})
 assert.equal((await upload(Buffer.from('invalid data'))).status,422)
 const bytes=Buffer.from('000000186674797069736f6d0000020069736f6d69736f32','hex')
 const response=await upload(bytes)
 assert.equal(response.status,201)
 const {url}=await response.json()
 const dest=base+url.replace('/scene/','/')
 const part=await fetch(dest,{headers:{Range:'bytes=4-7'}})
 assert.equal(part.status,206)
 assert.equal(part.headers.get('content-type'),'video/mp4')
 assert.equal(part.headers.get('content-range'),'bytes 4-7/24')
 assert.equal(await part.text(),'ftyp')
 assert.equal((await fetch(dest,{headers:{'x-test-view':'other'}})).status,404)
})
