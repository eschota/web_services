"""Isolated Cycles renderer for the physical orbit take, with no generative interpolation."""
import bpy,os,sys,json,time
from pathlib import Path
D=Path(__file__).resolve().parents[1]/'.work/orbit'
def setup(size=448,samples=12,renderer='OPTIX'):
 s=bpy.context.scene
 assert s.name.startswith('Candlelight') and s.camera and len(s.objects)>100
 assert Path(bpy.data.filepath).parent.resolve()==D.resolve()
 s.render.resolution_x=size;s.render.resolution_y=size*9//16
 s.render.resolution_percentage=100
 s.render.use_persistent_data=True
 s.render.threads_mode='FIXED';s.render.threads=14
 s.cycles.samples=samples
 s.cycles.device='CPU'
 if renderer!='CPU':
  p=bpy.context.preferences.addons['cycles'].preferences
  p.compute_device_type=renderer
  devices=p.get_devices_for_type(renderer)
  assert any(d.type==renderer for d in devices)
  for d in devices:d.use=(d.type==renderer)
  s.cycles.device='GPU'
  s.cycles.denoiser='OPTIX'
 return s
def run(frames,out='proof',size=448,samples=12,renderer='OPTIX',skip=False):
 s=setup(size,samples,renderer)
 target=D/out;target.mkdir(parents=True,exist_ok=True)
 result={}
 for f in frames:
  path=target/f'frame-{f:04}.png'
  if skip and path.is_file()and path.stat().st_size>5000:continue
  t=time.perf_counter()
  s.frame_set(f)
  s.render.filepath=str(path)
  bpy.ops.render.render(write_still=True)
  result[f]=round(time.perf_counter()-t,3)
  print('DONE',f,result[f],path.stat().st_size,flush=True)
 return result
if __name__=='__main__':
 args=sys.argv[sys.argv.index('--')+1:]
 frames=[]
 for seg in args[3].split(','):
  val=[int(x)for x in seg.split('-')]
  frames.extend(range(val[0],val[-1]+1))
 run(frames,args[0],int(args[1]),int(args[2]),args[4] if len(args)>4 else 'OPTIX',True)
