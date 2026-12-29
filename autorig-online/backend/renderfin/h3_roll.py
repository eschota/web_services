"""Second pass on an existing H3 video. Stabilize length of conditioning only.
No post-processing of generated video. No new external URL or path inputs.
"""
import uuid
from pathlib import Path
from . import config, routing
from .models import TASK_DONE

WORKFLOW = 'gen_video_minimax_h3_by_url.json'
# Source indices and the desired time of each conditioning sample. The initial
# roll reaches the stationary top a little early, so spread motion over the take.
GUIDES = ((19,24),(37,46),(53,68),(69,88),(83,105))

def resolve_source(queue, prompt):
    value = prompt.h3_roll_source_id
    try:
        job = str(uuid.UUID(value))
    except (ValueError, TypeError, AttributeError):
        raise ValueError('Expected a completed H3 video ID') from None
    if value != job or routing.resolve_workflow_file(prompt)[0] != WORKFLOW:
        raise ValueError('Profile roll requires an H3 video')
    src = queue.get(job)
    if not src or src.status != TASK_DONE or src.workflow_file != WORKFLOW:
        raise ValueError('No complete H3 source in this queue')
    if (prompt.user_name != src.prompt.user_name or not prompt.image_url or
            not prompt.image_url_end or prompt.image_url != src.prompt.image_url or
            prompt.image_url_end != src.prompt.image_url_end):
        raise ValueError('Source and pass must share the same owner and two endpoint images')
    if (prompt.video_prefix_url or prompt.control_video_url or prompt.reference_image_urls or
            any((p.frame_count,p.fps,p.main_size_width,p.main_size_height)!=(124,24,960,544)
                for p in (prompt,src.prompt))):
        raise ValueError('Roll mode requires 124 frames at 24 fps and 960 x 544 without other control inputs')
    expected = (config.RENDER_DIR / src.prompt.user_name / (job+'.mp4')).resolve()
    if (not expected.is_relative_to(config.RENDER_DIR.resolve()) or
            Path(src.output_path).resolve() != expected or not expected.is_file() or
            not 0 < expected.stat().st_size <= 90*1024*1024):
        raise ValueError('Source take is unavailable')
    return expected

def control_samples(path, width, height):
    import cv2
    import numpy as np
    cap=cv2.VideoCapture(str(path))
    try:
        if (not cap.isOpened() or int(cap.get(cv2.CAP_PROP_FRAME_COUNT))!=124 or
                abs(cap.get(cv2.CAP_PROP_FPS)-24)>.01 or (width,height)!=(960,544)):
            raise ValueError('Unexpected H3 source dimensions or time base')
        timing=dict(GUIDES);result=[]
        for i in range(124):
            ok,f=cap.read()
            if not ok or f.shape!=(height,width,3):
                raise ValueError('Incomplete roll reference')
            if i not in timing and i not in (0,123):
                continue
            m=(cv2.cvtColor(f,cv2.COLOR_BGR2GRAY)<145).astype('uint8')
            count,_,stats,_=cv2.connectedComponentsWithStats(m,8)
            if count<2:
                raise ValueError('No isolated dark subject in source roll')
            x,y,w,h,area=stats[1+stats[1:,4].argmax()].tolist()
            if min(x,y,width-x-w,height-y-h)<3 or area<width*height*.12 or w<width*.62:
                raise ValueError('Roll requires a centred, uncropped vehicle on a light background')
            if i==0:
                span=w
                origin=x+.5*w
                start_height=h
                continue
            if i==123:
                if abs(span-w)>4 or h<start_height*1.13:
                    raise ValueError('Incompatible side and top endpoints')
                break
            factor=span/w
            if abs(factor-1)>.15:
                raise ValueError('The reference moves outside the roll guide range')
            # One common magnification of both axes. Preserve roll and body
            # shape, registering the nose and tail in the guide only.
            mat=np.array([[factor,0,origin-.5-factor*(x+.5*w-.5)],
                          [0,factor,(height-1)*.5*(1-factor)]],np.float32)
            guide=cv2.warpAffine(f,mat,(width,height),flags=cv2.INTER_LANCZOS4,borderMode=cv2.BORDER_REPLICATE)
            ok,png=cv2.imencode('.png',guide)
            if not ok:raise ValueError('Could not encode video condition')
            result.append((timing[i],png.tobytes()))
        return result
    finally:
        cap.release()

def apply_guides(graph, guides):
    if not all(k in graph for k in ('i2v','guider','end_scale','video_vae')):
        raise ValueError('This server does not use the compatible H3 template')
    if [i for i,_ in guides] != [j for _,j in GUIDES]:
        raise ValueError('Incomplete roll controls')
    # Use the native FL2V path so the text encoder sees the end as well.
    graph['i2v']['inputs']['last_frame']=['end_scale',0]
    positive=['i2v',0]
    graph.pop('end_guide',None)
    for at,filename in guides:
        name=f'roll_{at}'
        graph[name+'_sample']={'class_type':'LoadImage','inputs':{'image':filename}}
        graph[name]={'class_type':'MiniMaxH3AddGuide','inputs':{
            'positive':positive,'latent':['i2v',1],'frame_idx':at,
            'vae':['video_vae',0],'image':[name+'_sample',0]}}
        positive=[name,0]
    graph['guider']['inputs']['conditioning']=positive
