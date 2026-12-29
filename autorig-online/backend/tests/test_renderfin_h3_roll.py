import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch,MagicMock
from renderfin import config,h3_roll
from renderfin.models import RenderPrompt,RenderTask,TASK_DONE

class TestH3Roll(unittest.TestCase):
    def setUp(self):
        self.prompt=RenderPrompt(work_flow=h3_roll.WORKFLOW,frame_count=124,fps=24,
                 main_size_width=960,main_size_height=544,image_url='https://h/one',image_url_end='https://h/two')
        self.source=RenderTask(prompt=self.prompt.model_copy(),workflow_file=h3_roll.WORKFLOW,status=TASK_DONE)
        self.prompt.h3_roll_source_id=self.source.id
        self.q=MagicMock()
        self.q.get.return_value=self.source

    def test_resolve_only_same_source(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(config,'RENDER_DIR',Path(tmp)):
            output=Path(tmp)/self.source.prompt.user_name/(self.source.id+'.mp4')
            output.parent.mkdir(exist_ok=True)
            output.write_bytes(b'fake')
            self.source.output_path=str(output)
            self.assertEqual(h3_roll.resolve_source(self.q,self.prompt),output)
            for key,value in [('image_url_end','different'),('user_name','different'),('video_prefix_url','incompatible'),('frame_count',100),('h3_roll_source_id','not-a-job')]:
                with self.assertRaises(ValueError):
                    h3_roll.resolve_source(self.q,self.prompt.model_copy(update={key:value}))

    def test_roll_links(self):
        graph={k:{'inputs':{}}for k in ['i2v','guider','end_guide','video_vae','end_scale']}
        h3_roll.apply_guides(graph,[(at,str(i)+'.png')for i,at in h3_roll.GUIDES])
        self.assertEqual(graph['i2v']['inputs']['last_frame'],['end_scale',0])
        self.assertNotIn('end_guide',graph)
        name=graph['guider']['inputs']['conditioning'][0]
        for _,at in reversed(h3_roll.GUIDES):
            node=graph[name]
            self.assertEqual(node['class_type'],'MiniMaxH3AddGuide')
            self.assertEqual(node['inputs']['frame_idx'],at)
            name=node['inputs']['positive'][0]
        self.assertEqual(name,'i2v')
    def test_reject_wrong_template(self):
        with self.assertRaises(ValueError):h3_roll.apply_guides({},[])
