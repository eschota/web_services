import unittest
from renderfin.models import RenderServer, RenderTask
from renderfin.queue import _matches_render
from renderfin.routing import QWEN_IMAGE_SCHEDULING_TOKEN


class ExplicitWorkflowTests(unittest.TestCase):
    def test_explicit_coverage(self):
        from types import SimpleNamespace
        token = QWEN_IMAGE_SCHEDULING_TOKEN
        qwen = "qwen_image21_edit_multi.json"
        task = SimpleNamespace(workflow_file=qwen)
        narrow = RenderServer(render_server_name="test-render", available_workflows=[qwen])
        self.assertTrue(_matches_render(narrow, token, task))
        self.assertFalse(_matches_render(narrow, "gen_image.json", task))
        self.assertFalse(_matches_render(narrow, token, None))
        self.assertFalse(_matches_render(narrow, token, SimpleNamespace(workflow_file="upscale_video_x2.json")))
        self.assertFalse(_matches_render(narrow, token, SimpleNamespace(workflow_file="qwen_image21_edit.json")))
        shared = RenderServer(render_server_name="other", available_workflows=[token])
        self.assertTrue(_matches_render(shared, token, task))
        self.assertTrue(_matches_render(shared, token, SimpleNamespace(workflow_file="upscale_video_x2.json")))
