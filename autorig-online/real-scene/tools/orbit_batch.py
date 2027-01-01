"""Render continuous camera ranges, reusing static geometry and shaders between frames."""
from pathlib import Path
import sys,bpy,time
sys.path.insert(0,str(Path(__file__).resolve().parent))
import orbit_render
args=sys.argv[sys.argv.index('--')+1:]
folder=orbit_render.D/args[0]
folder.mkdir(exist_ok=True)
s=orbit_render.setup(int(args[1]),int(args[2]),args[4] if len(args)>4 else 'OPTIX')
s.render.filepath=str(folder/'frame-')
s.render.use_overwrite=False
s.render.use_placeholder=False
s.render.use_file_extension=True
s.render.use_compositing=False
s.render.use_sequencer=False
s.render.use_motion_blur=False
for section in args[3].split(','):
 parts=[int(n) for n in section.split('-')]
 s.frame_start=parts[0];s.frame_end=parts[-1];s.frame_step=1
 t=time.monotonic()
 bpy.ops.render.render(animation=True)
 print('Range',section,'seconds',time.monotonic()-t,flush=True)

