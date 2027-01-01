"""Conform a Real Scene AI track to the exact scene frame intervals without blending frames."""
from pathlib import Path
import argparse,json,subprocess

def read_video(source):
    data=subprocess.check_output(['ffprobe','-v','error','-select_streams','v:0','-show_entries','stream=width,height,nb_frames,avg_frame_rate,duration','-of','json',str(source)])
    return json.loads(data)['streams'][0]

def assemble(scene,folder,output,fps):
    frames=sorted({item['frame'] for item in scene['items'] if 'frame' in item and item['state']=='completed'})
    sources=[]
    parts=[]
    for i,(a,b) in enumerate(zip(frames,frames[1:])):
        clip=next(v for v in scene['items'] if v.get('start')==a and v.get('end')==b)
        assert clip['mode']=='minimax' and clip['state']=='completed',(a,b,clip['state'])
        source=folder/f'{a}-{b}.mp4'
        info=read_video(source)
        assert int(info['nb_frames'])>1
        sources.append(source)
        length=b-a+(1 if b==frames[-1] else 0)
        parts.append(f'[{i}:v]settb=1/90000,setpts=N*{b-a}/({int(info["nb_frames"])-1}*{fps}*TB),fps={fps}:round=near,tpad=stop_mode=clone:stop_duration=0.1,trim=end_frame={length},setpts=PTS-STARTPTS,setsar=1[v{i}]')
    parts.append(''.join(f'[v{i}]' for i in range(len(sources)))+f'concat=n={len(sources)}:v=1:a=0[out]')
    command=['ffmpeg','-nostdin','-v','error','-y']
    for src in sources:command+=['-i',str(src)]
    command+=['-filter_complex',';'.join(parts),'-map','[out]','-an','-c:v','libx264','-crf','15','-preset','fast','-pix_fmt','yuv420p','-movflags','+faststart',str(output)]
    subprocess.run(command,check=True)
    stream=read_video(output)
    assert int(stream['nb_frames'])==frames[-1]-frames[0]+1
    print(output,stream)
if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('take',type=Path)
    parser.add_argument('folder',type=Path)
    parser.add_argument('output',type=Path)
    args=parser.parse_args()
    scene=json.loads(args.take.read_text(encoding='utf-8-sig'))
    assemble(scene,args.folder,args.output,scene['fps'])


