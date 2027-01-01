"""Conform a single physical shot, including the exact first and last scene samples."""
from pathlib import Path
import json,hashlib,sys,subprocess
import numpy as np
from PIL import Image
P=Path(__file__).resolve().parents[1]
D=P/'.work/orbit'
OUT=D/'media';OUT.mkdir(exist_ok=True)
FRAME=D/'master'/'frame-%04d.png'
KEYS=[1,150,186,222,246,278,330,450]
FILTER=("format=gbrp,split=2[base][glint];"
"[glint]lutrgb=r='max(0,val-172)*2.3':g='max(0,val-172)*2.3':b='max(0,val-172)*2.3',gblur=sigma=6:steps=2[halo];"
"[base][halo]blend=all_mode=screen:all_opacity=.19,"
"curves=all='0/0.012 0.07/0.063 0.22/0.195 0.48/0.421 0.72/0.685 0.91/0.915 1/0.99',"
"scale=448:252:flags=lanczos,setsar=1,format=yuv444p,unsharp=5:5:.39:3:3:0,format=yuv420p")
def ff(*args):
 subprocess.run(['ffmpeg','-hide_banner','-nostdin','-v','error','-y',*map(str,args)],check=True)
def sha(path):return hashlib.sha256(path.read_bytes()).hexdigest()
def meter(path):
 return json.loads(subprocess.check_output(['ffprobe','-v','error','-show_entries','stream=codec_name,width,height,avg_frame_rate,nb_frames,duration,sample_rate,pix_fmt','-of','json',str(path)]))['streams']
def clips(start,end,out,code=FILTER):
 for i in range(start,end+1):
  f=D/'master'/('frame-%04d.png'%i)
  assert f.exists() and f.stat().st_size>5000,f
 ff('-framerate',30,'-start_number',start,'-i',FRAME,'-frames:v',end-start+1,'-filter_complex',code,
    '-an','-c:v','libx264','-preset','medium','-crf',14,'-threads',5,'-pix_fmt','yuv420p','-movflags','+faststart',out)
 assert int(meter(out)[0]['nb_frames'])==end-start+1
def proof(root):
 for f in [1,186,222,246,278,450]:
  ff('-i',D/'master'/('frame-%04d.png'%f),'-filter_complex',FILTER,'-frames:v',1,root/f'grade-{f}.png')
def audit():
 cam=json.loads((D/'camera.json').read_text())
 xyz=np.array([q['eye']for q in cam[176:324]])
 aim=np.array([q['aim']for q in cam[176:324]])
 radius=np.linalg.norm((xyz-aim)[:,:2],axis=1)
 theta=np.unwrap(np.arctan2(xyz[:,0]-aim[:,0],aim[:,1]-xyz[:,1]))
 angle=float(np.rad2deg(theta[-1]-theta[0]))
 assert abs(angle-360)<1e-6 and np.min(np.diff(theta))>0 and np.ptp(radius)<1e-8
 checks={}
 for name,entry in json.loads((D/'pc2/parts.json').read_text()).items():
  arr=np.memmap(D/'pc2'/(name+'.pc2'),dtype='<f4',mode='r',offset=32,shape=(450,entry['verts'],3))
  delta=max(float(np.max(abs(arr[i]-arr[176])))for i in range(176,324))
  assert delta==0,name
  checks[name]={'vertices':entry['verts'],'max_drift_mm':delta*1000}
 a,b=[np.asarray(Image.open(D/'master'/('frame-%04d.png'%i)),dtype=float) for i in [177,324]]
 err=np.abs(a-b)
 report=dict(hold=[177,324],angle=angle,radius=float(radius.mean()),targetDeviation=float(abs(aim-aim[0]).max()),lensRange=[min(e['lens']for e in cam[176:324]),max(e['lens']for e in cam[176:324])],vertices=sum(v['vertices']for v in checks.values()),parts=checks,
            differenceAtIdenticalCamera={'mean8bit':float(err.mean()),'max8bit':float(err.max())})
 assert err.mean()<.3
 (D/'orbit-qa.json').write_text(json.dumps(report,indent=2))
 print(angle,report['vertices'],report['differenceAtIdenticalCamera'])
def package():
 output=P/'preview/Sura-Locked-Orbit.mp4'
 silent=P/'preview/Sura-Locked-Orbit-Silent.mp4'
 clips(1,450,silent)
 ff('-i',silent,'-i',D/'foley.wav','-map','0:v:0','-map','1:a:0','-t',15,'-c:v','copy','-c:a','aac','-b:a','192k','-ar','48000','-movflags','+faststart','-metadata','title=Sura | Candlelight | Locked orbit',output)
 streams=meter(output)
 assert len(streams)==2 and int(streams[0]['nb_frames'])==450 and all(float(s['duration'])==15. for s in streams)
 assert streams[0]['avg_frame_rate']=='30/1'
 ff('-i',output,'-f','null','-')
 print(streams)
 def record(path):
  return dict(id=sha(path),size=path.stat().st_size,name=path.name)
 metadata={'master':record(output),'keys':{},'clips':{}}
 for i,f in enumerate(KEYS):
  pic=OUT/f'Sura-{f:03}.png'
  ff('-i',silent,'-vf',f"select=eq(n\\,{f-1})",'-frames:v',1,pic)
  metadata['keys'][str(f)]=record(pic)
  if i==len(KEYS)-1:continue
  end=KEYS[i+1]
  dest=OUT/f'Sura-{f:03}-{end:03}.mp4'
  ff('-i',silent,'-vf',f'trim=start_frame={f-1}:end_frame={end},setpts=PTS-STARTPTS','-c:v','libx264','-crf','12','-pix_fmt','yuv420p','-an','-movflags','+faststart',dest)
  assert int(meter(dest)[0]['nb_frames'])==end-f+1
  metadata['clips'][str(f)]=record(dest)
 (D/'media-list.json').write_text(json.dumps(metadata,indent=2))
if __name__=='__main__':
 if 'grade' in sys.argv:proof(D)
 if 'orbit' in sys.argv:
  audit()
  clips(177,324,P/'preview/Sura-Orbit-Only.mp4')
 if 'all' in sys.argv:
  audit();package()

