"""Bake a render-only wardrobe and skinned frame cache. Source character is read-only."""
from pathlib import Path
import numpy as np
import math, json,struct,hashlib
R=Path(__file__).resolve().parents[1]
D=R/'.work/orbit'
M=D/'actor'
OUT=D/'pc2'
OUT.mkdir(exist_ok=True)
m=json.loads((M/'manifest.json').read_text())
bones=json.loads((M/'bones.json').read_text())
frame_map=np.array(m['frameMap'])
assert len(set(frame_map[176:324]))==1 and len(frame_map)==450
all_parts={}
def vectors(entry,key,count=3,dtype='<f4'):
 return np.fromfile(M/entry[key],dtype).reshape(-1,count)
def cache(entry):
 return np.memmap(M/entry['frames'],dtype='<f4',mode='r',shape=(m['storedFrames'],entry['vertexCount'],3))
def put(name,faces,points,material,loopuv=None,mode='flat',sub=0):
 faces=np.asarray(faces,dtype='<i4').reshape(-1,3)
 points=np.asarray(points,dtype='<f4')
 assert points.shape[0]==303 and points.shape[-1]==3 and 0<=faces.min() and faces.max()<points.shape[1]
 assert np.isfinite(points).all()
 np.asarray(faces,dtype='<i4').tofile(OUT/(name+'.tri'))
 if loopuv is not None:
  assert len(loopuv.reshape(-1,2))==faces.size
  np.asarray(loopuv,dtype='<f4').tofile(OUT/(name+'.uv'))
 with (OUT/(name+'.pc2')).open('wb')as f:
  f.write(struct.pack('<12siiffi',b'POINTCACHE2\0',1,points.shape[1],1.,1.,450))
  for j in frame_map:
   f.write(np.ascontiguousarray(points[j]).tobytes())
 all_parts[name]=dict(verts=points.shape[1],triangles=len(faces),uv=loopuv is not None,material=material,mode=mode,sub=sub,hold=hashlib.sha256(points[frame_map[176]].tobytes()).hexdigest())
 print(name,points.shape,len(faces),flush=True)

def prepare():
 group=[e for e in m['meshes'] if e['material'].startswith('Sura_Body')]
 for e in m['meshes']:
  name=e['material']
  if e in group:continue
  p=cache(e)
  uv=vectors(e,'uv',2)
  faces=vectors(e,'indices',3,'<u4')
  if name=='Sura_Head':
   bind=vectors(e,'bind')
   _,idx,rev=np.unique(np.round(bind,6),axis=0,return_index=True,return_inverse=True)
   put(name,rev.flatten()[faces],p[:,idx,:],name,uv[faces],sub=1)
  else:put(name,faces,p,name,uv[faces])
 # Unified smooth, opaque garment surface with a boot and glove finish.
 rest=np.vstack([vectors(e,'bind')for e in group])
 faces=np.vstack([vectors(e,'indices',3,'<u4')+sum(a['vertexCount']for a in group[:i]) for i,e in enumerate(group)])
 _,idx,rev=np.unique(np.round(rest,5),axis=0,return_index=True,return_inverse=True)
 faces=rev.flatten()[faces]
 rest=rest[idx]
 # Keep the contact footwear separate so toes cannot appear through the toe box.
 faces=faces[(rest[faces,2].min(axis=1)>.064)]
 use,rev=np.unique(faces,return_inverse=True)
 points=np.concatenate([cache(e) for e in group],axis=1)[:,idx[use],:]
 rest=rest[use]
 faces=rev.reshape(-1,3)
 # Relax fine surface details underneath the fitted suit with a stable rest-space weighting.
 src=faces.ravel()
 dst=np.roll(faces,1,axis=1).ravel()
 count=np.bincount(src,minlength=len(use)).clip(min=1)
 x,y,z=rest.T
 core=(np.abs(x)<.215)&(z>.70)&(z<1.405)
 weights=np.where(core,.56,.19).astype('f')[None,:,None]
 for _ in range(6):
  smooth=np.empty_like(points)
  for j,s in enumerate(points):
   for k in range(3):smooth[j,:,k]=np.bincount(src,weights=s[dst,k],minlength=len(use))/count
  points+=weights*(smooth-points)
 put('Stunt_suit',faces,points,'latex',sub=1)
def matrices(name):
 inv=np.linalg.inv(np.asarray(bones['bind'][name]['matrix']).reshape(4,4))
 fk=np.asarray([b[name]['matrix']for i,b in enumerate(bones['frames']) if i==0 or frame_map[i]!=frame_map[i-1]]).reshape(-1,4,4)
 return fk@inv
def posed(pts,n):
 mats=matrices(n)
 pts=np.asarray(pts)
 return (np.c_[pts,np.ones(len(pts))]@mats.transpose((0,2,1)))[:,:,:3]
def loft(rings,reverse=False):
 n=len(rings[0])
 faces=[]
 for i in range(len(rings)-1):
  for j in range(n):
   a=i*n+j;b=i*n+(j+1)%n
   faces.extend([(a,b,a+n),(b,b+n,a+n)])
 for j in range(1,n-1):
  end=(len(rings)-1)*n
  faces.extend([(0,j+1,j),(end,end+j,end+j+1)])
 faces=np.array(faces)
 pts=np.vstack(rings)
 v=pts[faces]
 vol=(v[:,0]*np.cross(v[:,1],v[:,2])).sum()
 if vol<0:faces=faces[:,::-1]
 return pts,faces
def boot(side):
 foot=np.array(bones['bind'][side+'Foot']['p'])
 toe=np.array(bones['bind'][side+'ToeBase']['p'])
 forward=toe-foot;forward[2]=0;forward/=np.linalg.norm(forward)
 across=np.array([-forward[1],forward[0],0.])
 up=np.array([0.,0.,1.])
 base=foot.copy();base[2]=0
 sections=[(-.070,.012,.021,.058),(-.063,.025,.005,.083),(-.050,.033,.001,.105),(-.025,.038,.002,.114),(-.005,.037,.004,.124),(.019,.036,.006,.110),(.044,.035,.007,.085),(.073,.040,.005,.064),(.100,.047,.000,.056),(.121,.047,.000,.051),(.146,.044,.000,.047),(.164,.038,.001,.043),(.174,.031,.005,.040),(.181,.015,.011,.035),(.184,.005,.015,.030)]
 for tag in ['Vamp','Sole']:
  rings=[]
  for f,w,low,high in sections:
   if tag=='Sole':
    if f<-.063 or f>.181:continue
    low,high,w=low-.006,low+.010,w*1.045
   r=[]
   for t in np.arange(28)*math.tau/28:
    c,s=math.cos(t),math.sin(t)
    x=w*math.copysign(abs(c)**.78,c)
    height=(high+low)*.5+(high-low)*.5*math.copysign(abs(s)**(.7 if s>0 else .45),s)
    r.append(base+f*forward+x*across+up*height)
   rings.append(r)
  v,faces=loft(rings)
  put(side+'_'+tag,faces,posed(v,side+'Foot'), 'sole' if tag=='Sole' else 'latex',sub=1)
 # Ankle transition follows the shin into the foot.
 rings=[]
 for z,w,l,off in [(.038,.028,.04,.006),(.056,.036,.056,.004),(.082,.038,.053,.001),(.11,.035,.05,-.006),(.136,.032,.04,-.011),(.16,.03,.037,-.012),(.182,.026,.029,-.014)]:
  rings.append([base+forward*off+across*math.cos(t)*w+forward*math.sin(t)*l+up*z for t in np.arange(28)*math.tau/28])
 v,faces=loft(rings)
 weight=np.clip((v[None,:,2:3]-.08)/.035,0,1)
 put(side+'_ankle',faces,posed(v,side+'Foot')*(1-weight)+posed(v,side+'Leg')*weight,'latex',sub=1)
def collar():
 # The collar follows two adjacent neck joints and is independent of the face atlas.
 rings=[]
 for z,w,front,back in [(1.420,.075,.145,.307),(1.451,.066,.161,.301),(1.474,.057,.184,.288),(1.495,.055,.176,.276),(1.505,.054,.166,.270),(1.512,.054,.165,.269),(1.515,.052,.165,.268),(1.516,.047,.169,.264)]:
  rings.append([np.array([.001+w*math.cos(t),(front+back)/2+(back-front)*math.sin(t)/2,z])for t in np.arange(48)*math.tau/48])
 v,faces=loft(rings)
 weight=np.clip((v[None,:,2:3]-1.433)/.056,0,1)
 put('High_collar',faces,posed(v,'Spine2')*(1-weight)+posed(v,'Neck')*weight,'latex',sub=1)
if __name__=='__main__':
 prepare()
 boot('Left');boot('Right');collar()
 (OUT/'parts.json').write_text(json.dumps(all_parts,indent=2))

