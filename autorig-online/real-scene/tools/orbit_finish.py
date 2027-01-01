from pathlib import Path
import bpy,math
from mathutils import Vector
ROOT=Path(__file__).resolve().parents[1]
D=ROOT/'.work/orbit'
def finish(s):
 assert s.name.startswith('Candlelight')and 'Sura | Motion cache'in s.collection.children
 actor=s.collection.children['Sura | Motion cache']
 for obj in s.objects:
  if obj.type!='LIGHT':continue
  if obj.name.startswith('Orbit ·'):
   obj.data.energy*=1.55 if obj.data.type=='POINT' else 1.14
   continue
  obj.data.energy*=dict(zip(['Amber key','Cool clerestory rim','Window edge','Nave skylight','Amber bounce','Vigil','Rim on approach'],[.56,.69,.35,.15,.50,.22,.72]))[obj.name]
  if obj.name in ['Vigil','Rim on approach','Amber bounce','Amber key','Cool clerestory rim','Window edge']:
   obj.light_linking.receiver_collection=actor
  if obj.name in ['Vigil','Amber key','Nave skylight']:obj.visible_glossy=False
  if obj.name=='Amber key':
   obj.data.color=(1,.755,.554)
  if obj.name=='Cool clerestory rim':
   obj.data.size=.66;obj.data.size_y=3.10
  if obj.name=='Rim on approach':
   obj.data.size=.47;obj.data.size_y=2.1
  if obj.name=='Vigil':
   obj.data.color=(1,.65,.42)
   obj.data.size=1.55
 s.world.node_tree.nodes.get('Background').inputs[1].default_value=.077
 s.view_settings.exposure=-.65
 s.view_settings.look='AgX - Medium High Contrast'
 for name in ['Sura | Eye L','Sura | Eye R']:
  b=bpy.data.materials[name].node_tree.nodes['Principled BSDF']
  b.inputs['Specular IOR Level'].default_value=.15
  b.inputs['Coat Weight'].default_value=.22
 def scalar(tree,src,f):
  m=tree.nodes.new('ShaderNodeMath');m.operation='MULTIPLY';tree.links.new(src,m.inputs[0]);m.inputs[1].default_value=f
  return m.outputs[0]
 def boost_color(tree,b,scale,tint=(1,1,1)):
  old=b.inputs['Base Color'].links[0].from_socket
  mix=tree.nodes.new('ShaderNodeMixRGB');mix.blend_type='MULTIPLY'
  mix.inputs[0].default_value=1.
  mix.inputs[2].default_value=(*[x*scale for x in tint],1.)
  tree.links.new(old,mix.inputs[1]);tree.links.new(mix.outputs[0],b.inputs['Base Color'])
 def wrinkle(m,scale,detail,amplitude,strength,mapping=None):
  t=m.node_tree;b=t.nodes['Principled BSDF']
  tex=t.nodes.new('ShaderNodeTexCoord').outputs['Generated']
  if mapping:
   vm=t.nodes.new('ShaderNodeVectorMath');vm.operation='MULTIPLY';vm.inputs[1].default_value=mapping;t.links.new(tex,vm.inputs[0]);tex=vm.outputs[0]
  noise=t.nodes.new('ShaderNodeTexNoise')
  noise.inputs['Scale'].default_value=scale;noise.inputs['Detail'].default_value=detail
  noise.inputs['Roughness'].default_value=.56;t.links.new(tex,noise.inputs['Vector'])
  bump=t.nodes.new('ShaderNodeBump')
  bump.inputs['Distance'].default_value=amplitude;bump.inputs['Strength'].default_value=strength
  if b.inputs['Normal'].is_linked:t.links.new(b.inputs['Normal'].links[0].from_socket,bump.inputs['Normal'])
  t.links.new(noise.outputs[0],bump.inputs['Height']);t.links.new(bump.outputs[0],b.inputs['Normal'])
  t.links.new(bump.outputs[0],b.inputs['Coat Normal'])
 m=bpy.data.materials['Sura | Complexion'];b=m.node_tree.nodes['Principled BSDF']
 boost_color(m.node_tree,b,.87,(1,.955,.93))
 b.inputs['Subsurface Weight'].default_value=.078
 b.inputs['Roughness'].default_value=.5
 wrinkle(m,230,2,.000077,.4)
 m=bpy.data.materials['Candlelight | Continuous black stunt suit'];b=m.node_tree.nodes['Principled BSDF']
 b.inputs['Base Color'].default_value=(.0029,.0039,.0054,1)
 b.inputs['Roughness'].default_value=.255
 b.inputs['Coat Weight'].default_value=.145
 b.inputs['Coat Roughness'].default_value=.15
 b.inputs['Specular IOR Level'].default_value=.36
 wrinkle(m,5.,3,.0014,.48,(4,1.2,28))
 m=bpy.data.materials['Long waves'];b=m.node_tree.nodes['Principled BSDF']
 b.inputs['Specular IOR Level'].default_value=.109
 b.inputs['Roughness'].default_value=.415
 if b.inputs.get('Anisotropic'):b.inputs['Anisotropic'].default_value=.4
 t=m.node_tree
 uv=t.nodes.new('ShaderNodeTexCoord').outputs['UV']
 lines=t.nodes.new('ShaderNodeVectorMath');lines.operation='MULTIPLY'
 lines.inputs[1].default_value=(500,2,1);t.links.new(uv,lines.inputs[0])
 noise=t.nodes.new('ShaderNodeTexNoise');noise.inputs['Scale'].default_value=2.4;noise.inputs['Detail'].default_value=1.3
 t.links.new(lines.outputs[0],noise.inputs[0])
 ramp=t.nodes.new('ShaderNodeMapRange')
 ramp.inputs['To Min'].default_value=.18;ramp.inputs['To Max'].default_value=.76
 t.links.new(noise.outputs[0],ramp.inputs[0]);t.links.new(ramp.outputs[0],b.inputs['Roughness'])
 for mat in bpy.data.materials:
  if mat.name.startswith('Orbit · Worn flagstone'):
   b=mat.node_tree.nodes['Principled BSDF']
   boost_color(mat.node_tree,b,.54)
  if mat.name.startswith('Orbit · Moonlit glass'):
   for n in mat.node_tree.nodes:
    if n.type=='EMISSION':n.inputs['Strength'].default_value=1.17
 s.camera.data.dof.aperture_fstop=7.6
 return s
if __name__=='__main__':
 s=finish(bpy.context.scene)
 path=D/'Night.blend'
 assert not path.exists()
 bpy.ops.wm.save_as_mainfile(filepath=str(path),compress=True,relative_remap=False)
