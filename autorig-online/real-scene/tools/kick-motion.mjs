import fs from 'node:fs/promises';
import { createHash } from 'node:crypto';
import * as T from 'three';
import { FBXLoader } from 'three/addons/loaders/FBXLoader.js';

const dir = '../ASStore26/TopDown3DController/project/Assets/TopDown3DController/Animations';
const map = new Map([
  ['Hips', 'rootx'], ['Spine', 'spine_01x'], ['Spine1', 'spine_02x'], ['Spine2', 'spine_03x'],
  ['Neck', 'neckx'], ['Head', 'headx'],
]);
const parents = { Hips: null, Spine: 'Hips', Spine1: 'Spine', Spine2: 'Spine1', Neck: 'Spine2', Head: 'Neck' };
for (const [side, suffix] of [['Left','l'], ['Right','r']]) {
  for (const [bone, original, parent] of [
    ['Shoulder','shoulder','Spine2'], ['Arm','arm_stretch','Shoulder'], ['ForeArm','forearm_stretch','Arm'],
    ['Hand','hand','ForeArm'], ['UpLeg','thigh_stretch','Hips'], ['Leg','leg_stretch','UpLeg'],
    ['Foot','foot','Leg'], ['ToeBase','toes_01','Foot'],
  ]) {
    map.set(side + bone, original + suffix);
    parents[side + bone] = ['Hips','Spine2'].includes(parent) ? parent : side + parent;
  }
}
const names = [...map.keys()];
const hashes = {};
const sources = [];
const json = {asset:{version:'2.0',generator:'Real Scene · AutoRig Pro motion normalization'},scene:0,
  scenes:[{nodes:[0]}],nodes:[],skins:[{joints:names.map((_,i)=>i),skeleton:0}],
  accessors:[],bufferViews:[],buffers:[],animations:[]};
const chunks = [];
let offset = 0;
function attribute(values, width) {
  const data = new Float32Array(values);
  const id = json.accessors.length;
  const item = {bufferView:id,componentType:5126,count:values.length/width,type:{1:'SCALAR',3:'VEC3',4:'VEC4'}[width]};
  if (width===1) Object.assign(item,{min:[0],max:[data.at(-1)]});
  json.accessors.push(item);
  json.bufferViews.push({buffer:0,byteOffset:offset,byteLength:data.byteLength});
  chunks.push(Buffer.from(data.buffer)); offset+=data.byteLength;
  return id;
}
for (const name of ['Running','Jump_forward','Kicking','Idle_combat_stance']) {
  const path=dir+'/'+name+'.fbx';
  const raw=await fs.readFile(path);
  hashes[name]=createHash('sha256').update(raw).digest('hex');
  const source=new FBXLoader().parse(raw.buffer.slice(raw.byteOffset,raw.byteOffset+raw.byteLength),'');
  const skeleton=source.getObjectByName('arp_dummy_mesh').skeleton;
  const bind=new Map();
  const nodes=new Map();
  for (const [key, original] of map) {
    const index=skeleton.bones.findIndex(node=>node.name===original);
    if(index<0)throw new Error('missing '+key);
    const matrix=skeleton.boneInverses[index].clone().invert();
    bind.set(key,{position:new T.Vector3().setFromMatrixPosition(matrix).multiplyScalar(.01),
      rotation:new T.Quaternion().setFromRotationMatrix(matrix.extractRotation(matrix)).normalize()});
    nodes.set(key,skeleton.bones[index]);
  }
  if(!json.nodes.length) {
    json.nodes=names.map(key=>{
      const parent=parents[key];
      const position=bind.get(key).position.clone();
      if(parent)position.sub(bind.get(parent).position);
      const children=names.map((name,i)=>parents[name]===key?i:-1).filter(i=>i>=0);
      return {name:key,translation:position.toArray(),...(children.length?{children}:{})};
    });
  }
  const mixer=new T.AnimationMixer(source);
  const clip=source.animations[0];
  const action=mixer.clipAction(clip).play();
  action.loop=T.LoopOnce; action.clampWhenFinished=true;
  const frames=Math.round(clip.duration*30);
  const channels=[],samplers=[],values=names.map(()=>[]);
  const rotations=new Map(),translations=[],times=[];
  for(let frame=0;frame<=frames;frame++) {
    times.push(frame/30);
    mixer.setTime(frame/30);
    source.updateMatrixWorld(true);
    for(const [i,key] of names.entries()) {
      const node=nodes.get(key);
      const rotation=node.getWorldQuaternion(new T.Quaternion()).multiply(bind.get(key).rotation.clone().invert()).normalize();
      rotations.set(key,rotation);
      const parent=parents[key];
      const local=parent ? rotations.get(parent).clone().invert().multiply(rotation).normalize() : rotation;
      const previous=values[i].length-4;
      if(previous>=0 && local.dot(new T.Quaternion().fromArray(values[i],previous))<0) {
        local.set(-local.x,-local.y,-local.z,-local.w);
      }
      values[i].push(...local.toArray());
    }
    translations.push(...nodes.get('Hips').getWorldPosition(new T.Vector3()).multiplyScalar(.01).toArray());
  }
  const input=attribute(times,1);
  function channel(node,path,data,width) {
    const output=attribute(data,width);
    channels.push({sampler:samplers.length,target:{node,path}});
    samplers.push({input,output,interpolation:'LINEAR'});
  }
  values.forEach((list,i)=>channel(i,'rotation',list,4));
  channel(0,'translation',translations,3);
  json.animations.push({name,channels,samplers});
  sources.push({file:path.slice(3),sha256:hashes[name],sourceFrameRate:30,frames:frames+1});
}
json.buffers.push({byteLength:offset});
const header=Buffer.from(JSON.stringify(json));
const padded=Buffer.concat([header,Buffer.alloc(-header.length & 3,32)]);
const file=Buffer.concat([Buffer.from('glTF'),Buffer.from(new Uint32Array([2,28+padded.length+offset,padded.length,0x4e4f534a]).buffer),
  padded,Buffer.from(new Uint32Array([offset,0x004e4942]).buffer),...chunks]);
await fs.mkdir('public/motion',{recursive:true});
await fs.writeFile('public/motion/flying-kick.glb',file);
await fs.writeFile('public/motion/provenance.json',JSON.stringify({
  output:'flying-kick.glb',sha256:createHash('sha256').update(file).digest('hex'),
  origin:'TopDown3DController / Auto-Rig Pro animation library',
  transformation:'Sampled 22 joints in their bind frames, keeping the original 30 fps motion curves. The studio combines the takes with an original airborne arc, trailing-leg tuck and timing ramp.',
  sources,
},null,2)+'\n');
console.log(file.length, sources);
