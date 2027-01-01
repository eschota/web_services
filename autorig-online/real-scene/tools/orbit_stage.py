"""Build the standalone lighting and cache scene. Never save over an existing user's scene."""
import bpy, numpy as np, json,sys,math,time
from pathlib import Path
from mathutils import Vector
ROOT=Path(__file__).resolve().parents[1]
D=ROOT/'.work/orbit';C=D/'pc2'
sys.path.insert(0,str(ROOT/'tools'))
def read(n):
 return json.loads(Path(n).read_text(encoding='utf-8-sig'))
def surface(label,color,rough=.4,metal=.0,coat=.0):
 m=bpy.data.materials.new(label);m.use_nodes=True
 bs=m.node_tree.nodes.get('Principled BSDF')
 bs.inputs['Base Color'].default_value=(*color,1)
 bs.inputs['Roughness'].default_value=rough
 bs.inputs['Metallic'].default_value=metal
 bs.inputs['Coat Weight'].default_value=coat
 bs.inputs['Coat Roughness'].default_value=.163
 return m,bs
def texture(m,i,data=False):
 file=D/'tex'/(str(i)+('.png' if i==14 else '.jpg'))
 node=m.node_tree.nodes.new('ShaderNodeTexImage')
 node.image=bpy.data.images.load(str(file),check_existing=True)
 if data:node.image.colorspace_settings.name='Non-Color'
 node.location=(-570,10)
 return node
def extract_textures():
 # Extract only the authored head, eyes and hair. No write access to the GLB.
 import struct
 folder=D/'tex';folder.mkdir(exist_ok=True)
 with (ROOT/'public/sura/sura.glb').open('rb') as f:
  signature,version,total,n,part=struct.unpack('<4sIIII',f.read(20))
  assert signature==b'glTF' and version==2 and part==0x4e4f534a
  gltf=json.loads(f.read(n))
  for idx in (0,1,2,9,10,11,12,13,14):
   image=gltf['images'][idx]
   buf=gltf['bufferViews'][image['bufferView']]
   path=folder/(str(idx)+('.png' if image['mimeType']=='image/png' else '.jpg'))
   f.seek(28+n+buf.get('byteOffset',0))
   raw=f.read(buf['byteLength'])
   if path.exists():
    assert path.read_bytes()==raw,'Texture revision differs: '+path.name
   else:path.write_bytes(raw)

def actor_materials():
 extract_textures()
 mats={}
 m,b=surface('Sura | Complexion',(.48,.27,.183),.405)
 mats['Sura_Head']=m
 b.inputs['Subsurface Weight'].default_value=.055
 b.inputs['Subsurface Scale'].default_value=.003
 b.inputs['Specular IOR Level'].default_value=.28
 tree=m.node_tree
 tree.links.new(texture(m,2).outputs['Color'], b.inputs['Base Color'])
 n=tree.nodes.new('ShaderNodeNormalMap');n.inputs['Strength'].default_value=.48
 tree.links.new(texture(m,0,True).outputs['Color'],n.inputs['Color'])
 tree.links.new(n.outputs['Normal'],b.inputs['Normal'])
 for side,tex in [('L',10),('R',12)]:
  m,b=surface('Sura | Eye '+side,(.18,.087,.032),.245,coat=.34)
  m.node_tree.links.new(texture(m,tex).outputs['Color'],b.inputs['Base Color'])
  mats['Sura_Eye_'+side]=m
 mats['Eyelashes']=surface('Lashes',(.006,.0035,.0028),.54)[0]
 mats['Hair_Scalp']=surface('Scalp',(.005,.003,.002),.76)[0]
 m,b=surface('Long waves',(.008,.0065,.006),.405)
 b.inputs['Specular IOR Level'].default_value=.27
 t=texture(m,14);tree=m.node_tree
 tree.links.new(t.outputs['Color'],b.inputs['Base Color'])
 # Use the authored coverage map. Hard cutouts keep overlap stable rather
 # than accumulating stochastic opacity on the back of the hair cards.
 threshold=tree.nodes.new('ShaderNodeMath');threshold.operation='GREATER_THAN'
 threshold.inputs[1].default_value=.385
 tree.links.new(t.outputs['Alpha'],threshold.inputs[0]);tree.links.new(threshold.outputs[0],b.inputs['Alpha'])
 n=tree.nodes.new('ShaderNodeNormalMap');n.inputs['Strength'].default_value=.37
 tree.links.new(texture(m,13,True).outputs['Color'],n.inputs['Color']);tree.links.new(n.outputs['Normal'],b.inputs['Normal'])
 mats['Hair']=m
 mats['Hair_Clip']=surface('Rose clips',(.72,.169,.235),.25,.33,.24)[0]
 m,b=surface('Candlelight | Continuous black stunt suit',(.0065,.008,.0115),.23,.025,.35)
 b.inputs['Coat Roughness'].default_value=.158
 b.inputs['IOR'].default_value=1.435
 mats['latex']=m
 mats['sole']=surface('Boot soles',(.008,.009,.011),.46,.0,.08)[0]
 return mats

def mesh_actor(scene):
 group=bpy.data.collections.new('Sura | Motion cache')
 scene.collection.children.link(group)
 mats=actor_materials()
 for name,d in read(C/'parts.json').items():
  n=d['verts']
  vertices=np.fromfile(C/(name+'.pc2'),'<f4',count=n*3,offset=32)
  triangles=np.fromfile(C/(name+'.tri'),'<i4')
  geo=bpy.data.meshes.new(name)
  geo.vertices.add(n);geo.vertices.foreach_set('co',vertices)
  geo.loops.add(len(triangles));geo.loops.foreach_set('vertex_index',triangles)
  geo.polygons.add(len(triangles)//3)
  geo.polygons.foreach_set('loop_start',np.arange(0,len(triangles),3,dtype='<i4'))
  geo.polygons.foreach_set('use_smooth',np.ones(len(triangles)//3,dtype=bool))
  geo.update(calc_edges=True)
  if d['uv']:
   uv=np.fromfile(C/(name+'.uv'),'<f4').reshape(-1,2)
   uv[:,1]=1-uv[:,1]
   geo.uv_layers.new(name='UVMap').data.foreach_set('uv',uv.ravel())
  obj=bpy.data.objects.new(name,geo)
  group.objects.link(obj);geo.materials.append(mats[d['material']])
  cache=obj.modifiers.new('Sura | world space samples','MESH_CACHE')
  cache.cache_format='PC2';cache.filepath=str(C/(name+'.pc2'));cache.frame_start=1.
  cache.forward_axis='POS_Y';cache.up_axis='POS_Z'
  cache.interpolation='LINEAR'
  if d['sub']:
   smooth=obj.modifiers.new('Finish','SUBSURF');smooth.levels=d['sub'];smooth.render_levels=d['sub']
  if name=='Stunt_suit':
   # The film wardrobe is a derived object. Original studio materials are unchanged.
   solid=obj.modifiers.new('Opaque garment thickness','DISPLACE')
   solid.strength=.0025;solid.mid_level=0.;solid.direction='NORMAL'
  obj['orbit_material']=d['material']
 return group
def camera(scene):
 data=bpy.data.cameras.new('Candlelight | Original lens')
 c=bpy.data.objects.new('Tracking camera',data);scene.collection.objects.link(c)
 c.rotation_mode='QUATERNION'
 data.sensor_width=35;data.sensor_fit='HORIZONTAL'
 data.clip_start=.017;data.clip_end=160
 data.dof.use_dof=True;data.dof.aperture_blades=8;data.dof.aperture_fstop=4.4
 scene.camera=c
 prev=None
 for entry in read(D/'camera.json'):
  f=entry['frame']
  c.location=Vector(entry['eye']);t=Vector(entry['aim'])
  q=(t-c.location).to_track_quat('-Z','Y')
  if prev is not None and q.dot(prev)<0:q.negate()
  c.rotation_quaternion=prev=q
  data.lens=entry['lens']
  data.dof.focus_distance=(t-c.location).length-.04
  data.keyframe_insert(data_path='lens',frame=f)
  data.keyframe_insert(data_path='dof.focus_distance',frame=f)
  for prop in ['location','rotation_quaternion']:c.keyframe_insert(data_path=prop,frame=f)
 return c
def area(label,xyz,target,power,size,hue):
 light=bpy.data.lights.new(label,'AREA');light.shape='RECTANGLE'
 light.energy=power;light.color=hue;light.size=size[0];light.size_y=size[1]
 obj=bpy.data.objects.new(label,light)
 bpy.context.scene.collection.objects.link(obj)
 obj.location=xyz;obj.rotation_euler=(Vector(target)-obj.location).to_track_quat('-Z','Y').to_euler()
 return obj
def configure(scene):
 scene.render.engine='CYCLES'
 scene.render.use_persistent_data=True
 scene.render.resolution_x=448;scene.render.resolution_y=252;scene.render.resolution_percentage=100
 scene.render.fps=30;scene.frame_start=1;scene.frame_end=450
 scene.render.image_settings.file_format='PNG'
 scene.render.image_settings.color_mode='RGB';scene.render.image_settings.color_depth='8'
 scene.render.image_settings.compression=12
 scene.view_settings.view_transform='AgX'
 scene.view_settings.look='AgX - Medium High Contrast';scene.view_settings.exposure=.26
 scene.cycles.samples=12;scene.cycles.max_bounces=4
 scene.cycles.use_animated_seed=False;scene.cycles.seed=223
 scene.cycles.use_adaptive_sampling=False
 scene.cycles.diffuse_bounces=1;scene.cycles.glossy_bounces=2;scene.cycles.transparent_max_bounces=12
 scene.cycles.use_denoising=True
 scene.cycles.sample_clamp_indirect=3.0;scene.cycles.sample_clamp_direct=28
 world=bpy.data.worlds.new('Indigo night');world.use_nodes=True
 world.node_tree.nodes.get('Background').inputs['Color'].default_value=(.16,.22,.38,1)
 world.node_tree.nodes.get('Background').inputs['Strength'].default_value=.15
 scene.world=world
def light_scene():
 area('Amber key',(-2.95,-3.15,3.42),(0,0,1.36),335,(1.9,3.1),(1,.60,.36))
 area('Cool clerestory rim',(3.25,2.1,4.55),(0,0,1.5),440,(1.2,4.5),(.44,.64,1))
 area('Window edge',(-3.25,3.0,2.98),(0,1,1.51),175,(.44,3.15),(1,.56,.28))
 area('Nave skylight',(0,-.5,6.5),(0,1,0),365,(2.3,6.2),(.46,.65,1))
 area('Amber bounce',(2.6,-4.3,1.6),(0,2,1.55),110,(.42,3.45),(1,.73,.49))
 area('Vigil',(-1.7,2.9,2.47),(0,4.14,1.48),132,(1.34,1.72),(1,.52,.29))
 area('Rim on approach',(1.62,6.91,2.84),(0,4.31,1.3),172,(1.2,2.4),(.38,.612,1))
def verify_cache(scene,group):
 checks={}
 for f in [1,150,177,238,324,450]:
  scene.frame_set(f)
  graph=bpy.context.evaluated_depsgraph_get()
  for name in ['Hair_Clip','Right_Sole','Sura_Eye_L']:
   obj=group.objects.get(name)
   if obj.modifiers.get('Finish'):continue
   n=len(obj.data.vertices)
   ref=np.fromfile(C/(name+'.pc2'),'<f4',count=n*3,offset=32+n*12*(f-1)).reshape(-1,3)
   eval_obj=obj.evaluated_get(graph)
   xyz=np.empty(n*3,'<f4');eval_obj.data.vertices.foreach_get('co',xyz)
   err=float(np.abs(xyz.reshape(-1,3)-ref).max())
   checks[f'{f}/{name}']=err
   if err>1e-4:raise ValueError((name,f,err,ref[0],xyz[:3]))
 return checks
def build(save_to,cathedral=True):
 import orbit_cathedral
 s=bpy.context.scene
 assert s.name.startswith('Candlelight') and len(s.objects)==0,(s.name,len(s.objects))
 configure(s)
 if cathedral:orbit_cathedral.build_cathedral()
 group=mesh_actor(s)
 camera(s);light_scene()
 validation=verify_cache(s,group)
 s.frame_set(186)
 s.render.filepath=str(D/'frames'/'f')
 for start,label in [(1,'Latch'),(139,'Liftoff'),(177,'Hold'),(324,'Release'),(353,'Ground'),(450,'Guard')]:s.timeline_markers.new(label,frame=start)
 assert not Path(save_to).exists()
 bpy.ops.wm.save_as_mainfile(filepath=str(save_to),compress=True,relative_remap=False)
 return {'name':s.name,'count':len(s.objects),'file':str(save_to),'max_cache_error_m':max(validation.values())}
