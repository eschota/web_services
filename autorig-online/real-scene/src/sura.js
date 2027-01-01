import { withSlotLibrary } from './slot-library.js'
import * as THREE from 'three';
import { GLTFLoader } from 'three/addons/loaders/GLTFLoader.js';

const rigs = new WeakMap();
const styles = new WeakMap();
const V = THREE.Vector3;
const Q = THREE.Quaternion;
const X = new V(1, 0, 0);
const Y = new V(0, 1, 0);
const Z = new V(0, 0, 1);
const rad = THREE.MathUtils.degToRad;
const turn = (axis, degrees) => new Q().setFromAxisAngle(axis, rad(degrees));
const smooth = (x, a = 0, b = 1) => THREE.MathUtils.smootherstep(x, a, b);

function bindRig(group) {
  group.updateWorldMatrix(true, true);
  const inverse = group.matrixWorld.clone().invert();
  const bones = new Map();
  const floorSamples = [];
  const eyelids = [];
  group.traverse(object => {
    if (object.isBone) {
      const relative = new THREE.Matrix4().multiplyMatrices(inverse, object.matrixWorld);
      const position = new V();
      const rotation = new Q();
      relative.decompose(position, rotation, new V());
      bones.set(object.name, {
        object, position, rotation,
        bindPosition: object.position.clone(),
        delta: new Q(), point: new V(),
      });
    }
    if (object.morphTargetDictionary?.Blink != null) eyelids.push(object);
    if (!object.isSkinnedMesh || !object.userData.suraSkin) return;
    const positions = object.geometry.attributes.position;
    const vertices = [];
    for (let i = 0; i < positions.count; i += 3) {
      const y = positions.getY(i);
      if (y < .61) vertices.push(i);
    }
    floorSamples.push({object, vertices});
  });
  const rig = { bones, floorSamples, eyelids, floorOffsets: new Map() };
  rigs.set(group, rig);
  return rig;
}

// All procedural targets are expressed in character space. The outer Group's
// translation, rotation and scale remain free for the scene editor to animate.
function articulate(bones, name, delta) {
  const bone = bones.get(name);
  const parent = bones.get(bone.object.parent.name);
  bone.delta.copy(delta);
  const target = delta.clone().multiply(bone.rotation);
  if (parent) {
    const parentRotation = parent.delta.clone().multiply(parent.rotation);
    target.premultiply(parentRotation.invert());
    bone.point.subVectors(bone.position, parent.position).applyQuaternion(parent.delta).add(parent.point);
  } else {
    bone.point.copy(bone.position);
  }
  bone.object.quaternion.copy(target);
  return bone;
}

function aim(bones, joint, end, desiredDirection) {
  const from = new V().subVectors(bones.get(end).position, bones.get(joint).position).normalize();
  return new Q().setFromUnitVectors(from, desiredDirection.clone().normalize());
}

function knees(bones, descent) {
  const hips = articulate(bones, 'Hips', turn(X, 5 * Math.sin(Math.PI * descent)));
  const lean = 10 * descent + 32 * Math.sin(Math.PI * descent);
  const shin = descent * 91;
  for (const side of ['Left', 'Right']) {
    const sign = side === 'Left' ? 1 : -1;
    const knee = side + 'Leg';
    const thigh = side + 'UpLeg';
    const ankle = side + 'Foot';
    const lower = new V(.022 * sign, -1, 0).applyQuaternion(turn(X, shin));
    const upper = new V(.046 * sign, -1, 0).applyQuaternion(turn(X, -lean));
    articulate(bones, thigh, aim(bones, thigh, knee, upper));
    articulate(bones, knee, aim(bones, knee, ankle, lower));
    const foot = turn(X, 147 * smooth(descent, .04, .98));
    articulate(bones, ankle, foot);
    articulate(bones, side + 'ToeBase', foot);
  }
  const anchor = bones.get('LeftFoot').point;
  // Roll over the forefoot while the knees lower, then extend the feet back.
  const z = -.028 + .083 * Math.sin(Math.PI * descent) - .189 * descent;
  const offset = new V(0, 0, z - anchor.z);
  hips.object.position.copy(hips.bindPosition).add(offset);
  for (const bone of bones.values()) bone.point.add(offset);
}

function arm(bones, side, reach, join, bow) {
  const sign = side === 'Left' ? 1 : -1;
  const shoulder = side + 'Shoulder';
  const upper = side + 'Arm';
  const lower = side + 'ForeArm';
  const hand = side + 'Hand';
  const chest = bones.get('Spine2');
  const collar = turn(Z, -sign * (10 - 4 * join))
    .multiply(turn(Y, -sign * join * 15)).multiply(chest.delta);
  const clavicle = articulate(bones, shoulder, collar);
  const start = new V().subVectors(bones.get(upper).position, clavicle.position)
    .applyQuaternion(collar).add(clavicle.point);
  const a = bones.get(upper).position.distanceTo(bones.get(lower).position);
  const b = bones.get(lower).position.distanceTo(bones.get(hand).position);
  const wrist = new V(.235 * sign, start.y - .383, start.z + .053);
  const raised = chest.point.clone().add(new V(.142 * sign, -.074, .294));
  const prayer = chest.point.clone().add(new V(.0195 * sign, -.038 - .017 * bow, .256));
  wrist.lerp(raised, reach).lerp(prayer, join);
  const line = wrist.sub(start);
  const distance = THREE.MathUtils.clamp(line.length(), Math.abs(b - a) + .002, a + b - .001);
  line.normalize();
  const along = (distance * distance + a * a - b * b) / (2 * distance);
  const height = Math.sqrt(Math.max(0, a * a - along * along));
  const pole = new V(.81 * sign, -.99, -.48);
  pole.addScaledVector(line, -pole.dot(line)).normalize();
  const elbow = line.clone().multiplyScalar(along).addScaledVector(pole, height);
  const fore = line.clone().multiplyScalar(distance).sub(elbow);
  const upperAim = aim(bones, upper, lower, elbow);
  const foreAim = aim(bones, lower, hand, fore);
  articulate(bones, upper, upperAim);
  const hanging = turn(Z, -sign * 87);
  const praying = turn(X, 5 + 4 * bow).multiply(turn(Z, -sign * 82)).multiply(turn(Y, 180));
  const palm = hanging.clone().slerp(praying, reach * .68 + join * .32);
  const foreDirection = fore.clone().normalize();
  const desiredUp = Y.clone().applyQuaternion(palm).projectOnPlane(foreDirection).normalize();
  const sourceUp = Y.clone().applyQuaternion(foreAim).projectOnPlane(foreDirection).normalize();
  const twist = Math.atan2(foreDirection.dot(sourceUp.clone().cross(desiredUp)), sourceUp.dot(desiredUp));
  foreAim.premultiply(new Q().setFromAxisAngle(foreDirection, twist * .8));
  articulate(bones, lower, foreAim);
  articulate(bones, hand, palm);
  for (const digit of ['Thumb', 'Index', 'Middle', 'Ring', 'Pinky']) {
    const relax = digit === 'Thumb' ? 3 : 9;
    const spread = digit === 'Thumb' ? -4 : 0;
    for (let i = 1; i <= 3; i++) {
      const fingerDelta = palm.clone()
        .multiply(turn(Z, -sign * relax * i * (1 - join)))
        .multiply(turn(Y, sign * spread * join));
      if (digit === 'Index') fingerDelta.multiply(turn(Z, sign * 7 * join));
      if (digit === 'Thumb') fingerDelta.multiply(turn(Z, sign * 18 * join));
      if (digit === 'Pinky') fingerDelta.multiply(turn(Y, -sign * 6 * join));
      articulate(bones, side + 'Hand' + digit + i, fingerDelta);
    }
  }
}

function floorOffset(group, rig, frame) {
  const key = Math.min(frame, 150);
  if (rig.floorOffsets.has(key)) return rig.floorOffsets.get(key);
  group.updateWorldMatrix(true, true);
  const point = new V();
  let low = Infinity;
  for (const { object, vertices } of rig.floorSamples) {
    // ApplyBoneTransform normally assumes mesh.matrixWorld equals its original
    // bind transform. Cancel the editable group transform explicitly here.
    const previous = object.bindMatrixInverse.clone();
    object.bindMatrixInverse.copy(object.matrixWorld).invert();
    for (const i of vertices) {
      point.fromBufferAttribute(object.geometry.attributes.position, i);
      object.applyBoneTransform(i, point);
      low = Math.min(low, point.y);
    }
    object.bindMatrixInverse.copy(previous);
  }
  const value = Number.isFinite(low) ? -.001 - low : 0;
  if (Number.isInteger(key)) rig.floorOffsets.set(key, value);
  return value;
}

export function poseSura(group, frame = 1) {
  const rig = rigs.get(group) || bindRig(group);
  const { bones } = rig;
  const t = (THREE.MathUtils.clamp(frame, 1, 150) - 1) / 149;
  const descent = smooth(t, .03, 1);
  const raise = smooth(t, .00, .53);
  const join = smooth(t, .23, .77);
  const bow = smooth(t, .34, 1);
  const breath = Math.sin((frame - 1) * .054);
  const sway = Math.sin(Math.PI * descent);
  knees(bones, descent);
  articulate(bones, 'Spine', turn(X, 5 * sway + bow * 2));
  articulate(bones, 'Spine1', turn(X, 10 * sway + bow * 5));
  articulate(bones, 'Spine2', turn(X, 10 * sway + bow * 8 + breath * .5));
  articulate(bones, 'Neck', turn(X, 5 * sway + 14 * bow + breath * .4));
  const head = articulate(bones, 'Head', turn(X, 4.5 + 4 * sway + bow * 17 + breath * .45));
  const blink = [37, 123, 215, 327, 416].reduce((value, when) =>
    Math.max(value, smooth(frame, when - 3, when) * (1 - smooth(frame, when + 1, when + 6))), 0);
  const prayerEyes = smooth(frame, 133, 149) * (1 - smooth(frame, 258, 279));
  for (const mesh of rig.eyelids) mesh.morphTargetInfluences[mesh.morphTargetDictionary.Blink] = Math.max(prayerEyes, blink);
  for (const side of ['Left', 'Right']) {
    articulate(bones, side + 'Eye', turn(X, 3.5 * bow).multiply(head.delta));
    arm(bones, side, raise, join, bow);
  }
  for (let i = 1; i <= 4; i++) {
    articulate(bones, 'Hair_0' + i, turn(X, -i * (bow * 2.4 + sway * 1.3)).multiply(head.delta));
  }
  bones.get('Hips').object.position.y += floorOffset(group, rig, frame);
  group.updateWorldMatrix(true, true);
  return group;
}

export function focusSura(group) {
  const rig = rigs.get(group) || bindRig(group);
  const a = rig.bones.get('LeftEye').object.getWorldPosition(new V());
  const b = rig.bones.get('RightEye').object.getWorldPosition(new V());
  return a.lerp(b, .5);
}

export function suraSlot(mesh, point, group) {
  for (let item = mesh; item && item !== group; item = item.parent) {
    if (item.userData.suraAccessory) return 'accessory';
    if (item.userData.suraHair) return 'hairStyle';
    if (item.userData.suraSlot) return item.userData.suraSlot;
  }
  if (!point || !group) return null;
  const local = group.worldToLocal(point.clone());
  const head = group.getObjectByName('Head');
  const spine = group.getObjectByName('Spine1');
  if (!head || !spine) return null;
  const headY = group.worldToLocal(head.getWorldPosition(new V())).y;
  const waistY = group.worldToLocal(spine.getWorldPosition(new V())).y;
  if (local.y > headY - .055) return 'hairStyle';
  return local.y > waistY ? 'top' : 'bottom';
}

function layersFor(explicit, selected, previous) {
  if (explicit === undefined && selected === undefined) return previous || ['office'];
  const ids = explicit ?? [selected];
  if (!Array.isArray(ids) || ids.some(id => !['office', 'skirt', 'swimsuit', 'base'].includes(id))) {
    throw new Error('Unknown Sura garment layer');
  }
  // Re-selecting one item brings it forward without a duplicate surface.
  return ids.filter((id, index) => id !== 'base' && ids.lastIndexOf(id) === index);
}

const hairOptions = ['waves', 'pony', 'bob'];
const accessoryOptions = { Hair_Clip: 'clips', HairWrap_Satin_B: 'wrap', HairCuff_Rose_B: 'cuff' };

function socketSelection(layers, allowed) {
  if (!Array.isArray(layers) || layers.some(item => !allowed.includes(item))) {
    throw new Error('Unknown Sura attachment');
  }
  return [...new Set(layers)];
}

export function setSuraStyle(group, {
  outfit, top, bottom, hairStyle, topLayers, bottomLayers, hairLayers, accessoryLayers,
} = {}) {
  const wardrobe = styles.get(group);
  if (!wardrobe) throw new Error('Expected a loaded Sura model');
  topLayers = layersFor(topLayers, top ?? outfit, wardrobe.topLayers);
  bottomLayers = layersFor(bottomLayers, bottom ?? outfit, wardrobe.bottomLayers);
  top = topLayers.at(-1) || 'base';
  bottom = bottomLayers.at(-1) || 'base';
  if (hairLayers === undefined && hairStyle !== undefined) {
    hairLayers = hairStyle === 'none' ? [] : [hairStyle];
  }
  hairLayers = socketSelection(hairLayers ?? wardrobe.hairLayers ?? ['waves'], hairOptions);
  hairStyle = hairLayers.at(-1) || 'none';
  const defaultAccessories = hairStyle === 'waves' ? ['clips'] : hairStyle === 'pony' ? ['wrap', 'cuff'] : [];
  accessoryLayers = socketSelection(accessoryLayers ?? wardrobe.accessoryLayers ?? defaultAccessories,
    Object.values(accessoryOptions));
  // Scene state controls visibility only. Every skinned mesh keeps its imported
  // geometry, bind weights, UVs and all original glTF material bindings.
  const layers={top:topLayers,bottom:bottomLayers,hairStyle:hairLayers,accessory:accessoryLayers};
  for (const entry of wardrobe.options) {
    entry.mesh.visible = layers[entry.slot].includes(entry.item);
  }
  const swim=top==='swimsuit'&&bottom==='swimsuit'&&!!wardrobe.inset;
  if(wardrobe.inset)wardrobe.inset.visible=swim;
  for(const mesh of wardrobe.body)mesh.visible=!swim;
  group.userData.posePreview = !(topLayers.length && bottomLayers.length);
  Object.assign(wardrobe, {topLayers, bottomLayers, hairStyle, hairLayers, accessoryLayers});
  Object.assign(group.userData, {
    top, bottom, hairStyle, topLayers: [...topLayers], bottomLayers: [...bottomLayers],
    hairLayers: [...hairLayers], accessoryLayers: [...accessoryLayers],
    outfit: top === bottom ? top : 'mixed',
  });
  return group;
}

export async function loadSura({ bindPose = false, ...style } = {}) {
  const gltf = await withSlotLibrary(new GLTFLoader()).loadAsync('/scene/sura/sura.glb?v=4addc993f9d0');
  return configureSura(gltf.scene, {bindPose,...style});
}

export function isSuraPackage(root) {
  const rig=root.getObjectByName('Sura_Armature');
  return rig?.userData.realScene?.profile === 'sura.v2' && !!root.getObjectByName('InsetBody')
    && !!root.getObjectByName('LeftEye') && !!root.getObjectByName('RightEye');
}

export function configureSura(group, {bindPose=false,...style}={}) {
  group.name = 'Sura';
  group.userData.suraProfile = true;
  const wardrobe = {options: [],body:[],inset:null};
  group.traverse(object => {
    if(object.userData.suraInset)wardrobe.inset=object;
    if(!object.isMesh)return;
    object.castShadow=object.receiveShadow=true;
    object.frustumCulled=false;
    const name=object.material?.name||'';
    if(accessoryOptions[name])object.userData.suraAccessory=accessoryOptions[name];
    const entry=suraItem(group,object);
    if(entry)wardrobe.options.push({mesh:object,...entry});
    if(name.startsWith('Sura_Body')&&object.parent.name!=='InsetBody'){
      object.userData.suraSkin=true;
      wardrobe.body.push(object);
    }
  });
  styles.set(group, wardrobe);
  setSuraStyle(group, style);
  bindRig(group);
  return bindPose ? group : poseSura(group, 1);
}

export function suraItem(root,mesh) {
  for(let node=mesh; node && node!==root; node=node.parent){
    const t=node.userData;
    if(t.suraAccessory)return {slot:'accessory',item:t.suraAccessory};
    if(t.suraHair)return {slot:'hairStyle',item:t.suraHair};
    if(t.suraSlot&&t.suraOutfit)return {slot:t.suraSlot,item:t.suraOutfit};
  }
  return null;
}

export function suraMeshes(root,slot,item) {
  const meshes=[];
  root.traverseVisible(n=>{
    if(!n.isMesh)return;
    const tag=suraItem(root,n);
    if(tag?.slot===slot&&tag.item===item)meshes.push(n);
  });
  return meshes;
}
