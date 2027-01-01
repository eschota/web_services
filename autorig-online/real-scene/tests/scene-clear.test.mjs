import assert from 'node:assert/strict'
import test from 'node:test'
import {createAIQueue} from '../src/ai-queue.js'
import {setTimeout as sleep} from 'node:timers/promises'

test('clear covers stale image receipts, local timers and pending keys of this scene only',async t=>{
  const sent=[]
  const queue=createAIQueue({render:{cancelPending:async ids=>{
    sent.push(ids)
    return {cancelled:ids.length,running:0,unknown:0}
  }},capture:()=>assert.fail('cancelled before capture'),pollMs:100000})
  t.after(()=>queue.dispose())
  const doc={id:'studio',aiKeys:[{frame:1,prompt:'Draft'},
    {frame:2,prompt:'Waiting',state:'pending',taskId:'waiting',digest:'a',taskSceneId:'studio'},
    {frame:3,prompt:'Live',state:'rendering',taskId:'running',digest:'b',taskSceneId:'studio'},
    {frame:4,prompt:'Finished',state:'completed',url:'url',digest:'c'}],
    aiCache:[{taskId:'stale',state:'pending',kind:'still',sceneId:'studio',digest:'d'},
      {taskId:'other',state:'pending',kind:'still',sceneId:'another',digest:'e'},
      {taskId:'movie',state:'pending',kind:'video',sceneId:'studio',digest:'f'}]}
  queue.attach(doc)
  queue.schedule(1,{x:1})
  assert.equal(queue.waitingCount(),3)
  assert.deepEqual(await queue.clearWaiting(),{cancelled:3,running:0,unknown:0})
  assert.deepEqual(sent,[['waiting','stale']])
  assert.deepEqual(doc.aiKeys.map(k=>k.state),['cancelled','cancelled','rendering','completed'])
  assert.equal(queue.waitingCount(),0)
  assert.equal(doc.aiKeys[0].prompt,'Draft')
})
test('an image claimed by a worker during cancellation continues polling until it completes',async t=>{
  let finish,started
  const submitted=new Promise(done=>{started=done})
  const render={submitStill:()=>new Promise(done=>{finish=done;started()}),
    cancelPending:async ids=>{assert.deepEqual(ids,['race']);return {running:1,cancelled:0,unknown:0}},
    taskStatus:async()=>({state:'completed',url:'final'})}
  const queue=createAIQueue({render,capture:async()=>({rgb:1,depthEnabled:false}),pollMs:6})
  t.after(()=>queue.dispose())
  const doc={id:'studio',aiKeys:[{frame:1,prompt:'Still'}]}
  queue.attach(doc)
  const pending=queue.flush(1,{x:1})
  await submitted
  const clear=queue.clearWaiting()
  finish({id:'race'})
  assert.equal((await clear).running,1)
  await pending
  for(let i=0;i<40&&!doc.aiKeys[0].url;i++)await sleep(6)
  assert.equal(doc.aiKeys[0].url,'final')
  assert.equal(queue.waitingCount(),0)
})
