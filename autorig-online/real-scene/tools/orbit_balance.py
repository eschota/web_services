"""Final film lighting. All sources belong to world space, none are attached to the camera."""
import bpy
from orbit_stage import D,area
def balance(s):
 actor=s.collection.children['Sura | Motion cache']
 s.view_settings.exposure=.20
 s.view_settings.look='AgX - Medium High Contrast'
 s.world.node_tree.nodes.get('Background').inputs[1].default_value=.108
 for n,e in [('Vigil',23),('Amber key',251),('Cool clerestory rim',318),('Window edge',104),('Nave skylight',123),('Amber bounce',95)]:
  s.objects[n].data.energy=e
 s.objects['Amber key'].visible_glossy=True
 s.objects['Amber key'].data.size=1.2
 s.objects['Amber key'].data.size_y=2.48
 s.objects['Amber key'].data.specular_factor=.48
 for obj in s.objects:
  if obj.type=='LIGHT' and obj.name.startswith('Orbit · Clerestory'):obj.data.energy=53
 def edge(*args):
  obj=area(*args)
  obj.light_linking.receiver_collection=actor
  return obj
 edge('Blue arch',(-3.1,1.6,2.6),(0,0,1.53),162,(.5,3.65),(.52,.71,1.))
 edge('Amber return',(1.8,-3.3,2.65),(0,0,1.42),89,(1.12,1.86),(1,.71,.48))
 edge('High silk',(0,-1.5,4.53),(0,0,1.65),132,(2.64,.58),(.78,.865,1))
 for i,y in enumerate([-7.3,4.3,12.1]):
  b=area('Nave bounce '+str(i),(-.85,y,6.45),(0,y-1,1.35),300 if i!=1 else 158,(6,6),(.63,.7,.93))
  b.visible_glossy=False
 for sign in [-1,1]:
  b=area('Side aisle bounce', (sign*4.5,1.55,4.2),(sign*9.35,-1,2.12),310,(3.,6.),(.86,.72,.60))
  b.visible_glossy=False
 for mat in bpy.data.materials:
  if mat.name.startswith('Orbit · Worn flagstone'):
   for n in mat.node_tree.nodes:
    if n.type=='BUMP':
     n.inputs['Distance'].default_value=.008
     n.inputs['Strength'].default_value=.66
   for n in mat.node_tree.nodes:
    if n.type=='MAP_RANGE':
     n.inputs['To Min'].default_value=.17
     n.inputs['To Max'].default_value=.46
  if mat.name.startswith('Orbit · Moonlit glass'):
   for n in mat.node_tree.nodes:
    if n.type=='EMISSION':n.inputs['Strength'].default_value=.87
 # Subtle warm and cold hair highlights. Retain the authored card alpha.
 b=bpy.data.materials['Long waves'].node_tree.nodes['Principled BSDF']
 b.inputs['Specular IOR Level'].default_value=.148
 return s

