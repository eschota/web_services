"""Production regression: a dead model endpoint starved F5's successful video work."""
import asyncio
import time
import unittest
from unittest.mock import AsyncMock, MagicMock, patch
from renderfin import comfy_adapter, config, model_eligibility
from renderfin.models import RenderPrompt, RenderServer, RenderTask, TASK_RENDERING
from renderfin.queue import RenderQueue

VIDEO = 'gen_video_minimax_h3_by_url.json'

def server(name, status, token):
    return RenderServer(render_server_name=name, status=status,
                        render_server_url='http://127.0.0.1:18488',
                        available_workflows=[token])

def render():
    return RenderTask(workflow=VIDEO, prompt=RenderPrompt(prompt='coupe', checkpoint='model.safetensors'))

class LongQueueTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.f5=server('f5','online',VIDEO)
        reg=MagicMock()
        reg.all.return_value=[server('unreachable','offline',VIDEO),self.f5,server('image','online','gen_image.json')]
        reg.get.return_value=self.f5
        self.q=RenderQueue(reg,client=MagicMock())

    async def test_inventory_is_scoped_before_io(self):
        task=render()
        self.q._tasks[task.id]=task
        with patch.object(model_eligibility,'eligible_names',new=AsyncMock(return_value={'f5'})) as probe, \
             patch.object(self.q,'_ensure_workload_lease',new=AsyncMock()), \
             patch.object(self.q,'_submit_task',new=AsyncMock()) as send:
            self.assertTrue(await self.q._dispatch_pending([task],{},{}))
            self.assertEqual(list(probe.await_args.args[1]),[self.f5])
            send.assert_awaited_once_with(task,self.f5)

    async def test_old_success_goes_to_finisher_before_timeout(self):
        t=render()
        t.status=TASK_RENDERING
        t.server_name='f5'
        t.comfy_prompt_id='precise-old-prompt'
        t.started_at=time.time()-config.TASK_TIMEOUT_SECONDS-3600
        self.q._tasks[t.id]=t
        result={'outputs':{'test':{}}}
        with patch.object(comfy_adapter,'poll_history',new=AsyncMock(return_value=('success',result))) as history, \
             patch.object(self.q,'_fail',new=AsyncMock()) as fail, \
             patch.object(self.q,'_finish_guarded',new=AsyncMock()) as finish:
            await self.q._poll_rendering()
            await asyncio.gather(*self.q._finishers.values())
            self.assertEqual(history.await_args.args[2],t.comfy_prompt_id)
            finish.assert_awaited_once_with(t,self.f5,result)
            fail.assert_not_awaited()

    async def test_running_prompt_still_times_out(self):
        t=render()
        t.status=TASK_RENDERING
        t.server_name='f5'
        t.comfy_prompt_id='still-running'
        t.started_at=time.time()-config.TASK_TIMEOUT_SECONDS-3600
        self.q._tasks[t.id]=t
        with patch.object(comfy_adapter,'poll_history',new=AsyncMock(return_value=('pending',None))), \
             patch.object(self.q,'_fail',new=AsyncMock()) as fail:
            await self.q._poll_rendering()
            fail.assert_awaited_once_with(t,'render timeout')

    async def test_history_polled_before_dispatch(self):
        visits=[]
        async def poll(): visits.append('poll')
        async def dispatch():
            visits.append('dispatch')
            return False
        self.q._tick_count=2
        self.q._poll_rendering=poll
        self.q._dispatch_one=dispatch
        await self.q.tick()
        self.assertEqual(visits[:2],['poll','dispatch'])
