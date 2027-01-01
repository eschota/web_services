import * as THREE from 'three';
import { FBXLoader } from 'three/addons/loaders/FBXLoader.js';
import { GLTFLoader } from 'three/addons/loaders/GLTFLoader.js';
import { BVHLoader } from 'three/addons/loaders/BVHLoader.js';
import { assertSelfContainedGlb, validateBoneClip } from './viewer-v3-contract.js';
import { makeRootMotionInPlace, optimizeAnimationClipsForViewer } from './task-viewer-animation-optimizer.js';

// The AutoRig task viewer strips common namespaces before matching clip tracks.
// Here aliases additionally cover Mixamo, UE mannequins, VRM, Rigify and Bip01.
const aliases = {
  root: 'root', master: 'root', pelvis: 'hips', hip: 'hips', hips: 'hips',
  spine: 'spine', spine0: 'spine', spine1: 'spine1', spine2: 'spine2',
  chest: 'spine1', upperchest: 'spine2', torso: 'spine', neck1: 'neck',
  collar: 'shoulder', clavicle: 'shoulder', upperarm: 'arm',
  lowerarm: 'forearm', elbow: 'forearm', wrist: 'hand', palm: 'hand',
  thigh: 'upleg', upperleg: 'upleg', calf: 'leg', knee: 'leg', lowerleg: 'leg',
  shin: 'leg', ankle: 'foot', toes: 'toebase', toe: 'toebase', ball: 'toebase',
  little: 'pinky',
};

export function boneKey(name) {
  let raw = String(name || '').replace(/^.*[:|/]/, '')
    .replace(/^(?:mixamorig\d*|armature|rig(?!ht)|bip0*1|def|j_bip|cf_j)[_ .-]*/i, '')
    .replace(/^spine_0([1-3])$/i, (_, level) => ['spine', 'spine1', 'spine2'][level - 1])
    .toLowerCase();
  let side = '';
  const end = raw.match(/[_. -](l|r|left|right)$/);
  const start = raw.match(/^(left|right|[lr](?=[_. -]))/);
  const token = end?.[1] || start?.[1];
  if (token) {
    side = token.startsWith('l') ? 'left' : 'right';
    raw = end ? raw.slice(0, -end[0].length) : raw.slice(start[0].length);
  }
  raw = raw.replace(/[^a-z0-9]/g, '').replace(/^0+/, '').replace(/(?<=\D)0+(?=\d)/g, '');
  const finger = raw.match(/^(?:hand)?(thumb|index|middle|ring|pinky|little)([123])$/);
  if (finger) return side + 'hand' + (aliases[finger[1]] || finger[1]) + finger[2];
  return side + (aliases[raw] || raw);
}

const vector = new THREE.Vector3();
const quaternion = new THREE.Quaternion();

export function snapshotRig(root, animationNodes = null) {
  root.updateWorldMatrix(true, true);
  const rootInverse = root.getWorldQuaternion(new THREE.Quaternion()).invert();
  const inverseMatrix = root.matrixWorld.clone().invert();
  const joints = new Map();
  const byName = new Map();
  const morphMeshes = new Map();
  root.traverse(node => {
    if (node.morphTargetInfluences) morphMeshes.set(node.name, node);
    if (!node.isBone && !animationNodes?.has(node.name)) return;
    const key = boneKey(node.name);
    const parent = node.parent?.getWorldQuaternion(new THREE.Quaternion()) || new THREE.Quaternion();
    const entry = {
      node, key,
      rotation: node.quaternion.clone(),
      position: node.position.clone(),
      scale: node.scale.clone(),
      restPosition: node.getWorldPosition(new THREE.Vector3()).applyMatrix4(inverseMatrix),
      parentRotation: parent.premultiply(rootInverse),
      parentScale: node.parent?.getWorldScale(new THREE.Vector3()).divide(root.getWorldScale(new THREE.Vector3())) || new THREE.Vector3(1, 1, 1),
    };
    if (!joints.has(key)) joints.set(key, entry);
    // Some Blender FBX exports include a coincident end marker with the name
    // of its parent. A name binding must resolve to the articulated joint.
    if (!byName.has(node.name)) byName.set(node.name, entry);
    byName.set(node.uuid, entry);
  });
  const bones = [...new Set(byName.values())];
  const named = bones.filter(entry => byName.get(entry.node.name) === entry);
  let leg = 0;
  for (const side of ['left', 'right']) {
    const [upper, lower, foot] = ['upleg', 'leg', 'foot'].map(k => joints.get(side + k)?.restPosition);
    if (upper && lower && foot) {
      leg = upper.distanceTo(lower) + lower.distanceTo(foot);
      if (leg > 0) break;
    }
  }
  return { root, joints, bones, named, byName, morphMeshes, leg };
}

function restoreBindPose(root) {
  // FBX often stores the current action in the node transforms. Build each
  // local rest matrix from the skin cluster's inverse binds, including a
  // non-bone armature parent (commonly rotated 90 degrees on Blender export).
  root.updateWorldMatrix(true, true);
  const bind = new Map();
  root.traverse(mesh => {
    if (!mesh.isSkinnedMesh) return;
    mesh.skeleton.bones.forEach((bone, index) => {
      const inverse = mesh.skeleton.boneInverses[index];
      if (bone && inverse && !bind.has(bone)) bind.set(bone, inverse.clone().invert());
    });
  });
  for (const [bone, matrix] of bind) {
    const parent = bind.get(bone.parent) || bone.parent?.matrixWorld;
    const local = parent ? parent.clone().invert().multiply(matrix) : matrix;
    local.decompose(bone.position, bone.quaternion, bone.scale);
  }
  root.updateWorldMatrix(true, true);
}

function parseBinding(track) {
  const binding = THREE.PropertyBinding.parseTrackName(track.name);
  const name = binding.objectName === 'bones' ? binding.objectIndex : binding.nodeName;
  return { name, property: binding.propertyName, index: binding.propertyIndex };
}

export function motionRig(file) {
  const animated = new Set();
  for (const clip of file.clips) {
    for (const track of clip.tracks) {
      const { name, property } = parseBinding(track);
      if (name && ['quaternion', 'position', 'scale'].includes(property)) animated.add(name);
    }
  }
  // A motion-only glTF may omit the skins array, even when its animated
  // hierarchy still contains the exact bone names used by the target.
  return snapshotRig(file.root, animated);
}

function pathJoint(rig, name) {
  return rig.byName.get(name) || rig.joints.get(boneKey(name));
}

function trackEvaluator(track, source, target, scaleRatio, inPlaceTrack) {
  const original = track.createInterpolant();
  const inPlace = inPlaceTrack === track ? original : inPlaceTrack.createInterpolant();
  const { property } = parseBinding(track);
  if (property === 'quaternion') {
    // Express the source's rest-relative swing in the target parent's bind frame.
    // This is essential for rigs exported from Blender with a non-identity bone roll.
    const basis = target.parentRotation.clone().invert().multiply(source.parentRotation);
    const right = source.rotation.clone().invert().multiply(basis.clone().invert()).multiply(target.rotation);
    return (time, options, weight) => {
      quaternion.fromArray(original.evaluate(time)).normalize();
      if (options.retarget !== false) quaternion.premultiply(basis).multiply(right).normalize();
      target.node.quaternion.slerpQuaternions(target.rotation, quaternion, weight);
    };
  }
  if (property === 'position') {
    const basis = target.parentRotation.clone().invert().multiply(source.parentRotation);
    const root = ['hips', 'root'].includes(source.key);
    const inverseParent = target.parentRotation.clone().invert();
    const first = new THREE.Vector3().fromArray(original.evaluate(0)).sub(source.position)
      .multiply(source.parentScale).applyQuaternion(source.parentRotation);
    return (time, options, weight) => {
      const sampler = options.inPlace === false || options.retarget !== false ? original : inPlace;
      vector.fromArray(sampler.evaluate(time));
      if (options.retarget !== false) {
        vector.sub(source.position).multiply(source.parentScale);
        if (root && options.inPlace !== false) {
          // The FBX root can be Z-up even though its Three scene is Y-up.
          vector.applyQuaternion(source.parentRotation);
          vector.x = first.x;
          vector.z = first.z;
          vector.applyQuaternion(inverseParent);
        } else vector.applyQuaternion(basis);
        vector.multiplyScalar(scaleRatio).divide(target.parentScale).add(target.position);
      }
      target.node.position.lerpVectors(target.position, vector, weight);
    };
  }
  if (property === 'scale') {
    return (time, options, weight) => {
      vector.fromArray(original.evaluate(time));
      if (options.retarget !== false) vector.divide(source.scale).multiply(target.scale);
      target.node.scale.lerpVectors(target.scale, vector, weight);
    };
  }
}

export function prepareClip(clip, source, target, native = false) {
  const clips = native ? optimizeAnimationClipsForViewer([clip], target.root, {
    parseTrackName: THREE.PropertyBinding.parseTrackName, inPlaceRootMotion: false,
  }).clips : [clip];
  const selected = clips[0];
  const roots = new Set([...source.joints.values()].filter(b => ['hips', 'root'].includes(b.key))
    .map(b => b.node.name));
  const fixed = makeRootMotionInPlace(selected, roots, { parseTrackName: THREE.PropertyBinding.parseTrackName });
  const channels = [];
  const mapped = new Set();
  const descriptors = [];
  const scaleRatio = source.leg && target.leg ? target.leg / source.leg : 1;
  for (const [index, track] of selected.tracks.entries()) {
    const { name, property, index: morphIndex } = parseBinding(track);
    if (property === 'morphTargetInfluences') {
      const mesh = target.morphMeshes.get(name);
      if (!mesh) continue;
      const interpolant = track.createInterpolant();
      const offset = morphIndex === undefined ? 0 : (mesh.morphTargetDictionary?.[morphIndex] ?? Number(morphIndex));
      if (!Number.isInteger(offset) || offset < 0) continue;
      channels.push((time, _options, weight) => {
        const values = interpolant.evaluate(time);
        for (let i = 0; i < values.length && i + offset < mesh.morphTargetInfluences.length; i++) {
          mesh.morphTargetInfluences[offset + i] = values[i] * weight;
        }
      });
      continue;
    }
    const joint = pathJoint(source, name);
    const dest = pathJoint(target, name);
    if (!joint || !dest || !['position', 'scale', 'quaternion'].includes(property)) continue;
    if (!native && property !== 'quaternion' && !['hips', 'root'].includes(joint.key)) continue;
    if (!native && property === 'scale') continue;
    if (!track.times.length || !track.values.every(Number.isFinite)) continue;
    const evaluator = trackEvaluator(track, joint, dest, scaleRatio, fixed.tracks[index]);
    if (!evaluator) continue;
    channels.push(evaluator);
    mapped.add(dest.node.name);
    if (track.times.length >= 2 && !track.createInterpolant.isInterpolantFactoryMethodGLTFCubicSpline) {
      descriptors.push({
        nodeName: dest.node.name, propertyName: property, times: track.times,
        values: track.values, valueSize: track.getValueSize(),
      });
    }
  }
  if (!channels.length) return null;
  if (descriptors.length && selected.duration > 0) {
    try {
      validateBoneClip(selected, descriptors, mapped);
    } catch (error) {
      // A static pose is still useful as a keyed animation source.
      if (!error.message.includes('nonconstant')) throw error;
    }
  }
  return {
    mapped: mapped.size,
    apply(seconds, options) {
      const speed = Number.isFinite(options.speed) ? options.speed : 1;
      const elapsed = seconds * speed + (Number(options.offset) || 0);
      const duration = selected.duration;
      const time = duration <= 0 ? 0 : options.loop === false
        ? THREE.MathUtils.clamp(elapsed, 0, duration) : THREE.MathUtils.euclideanModulo(elapsed, duration);
      const weight = THREE.MathUtils.clamp(options.weight ?? 1, 0, 1);
      for (const channel of channels) channel(time, options, weight);
    },
  };
}

export async function readAnimation(url, filename) {
  const ext = filename.toLowerCase().split('.').pop().split(/[?#]/)[0];
  if (ext === 'fbx') {
    // Motion import consumes only the skeleton. Never issue requests to
    // workstation absolute paths or missing texture sidecars embedded by FBX.
    const response = await fetch(url);
    if (!response.ok) throw new Error(`Motion file unavailable (${response.status})`);
    const manager = new THREE.LoadingManager();
    manager.setURLModifier(() => 'data:image/gif;base64,R0lGODlhAQABAAAAACwAAAAAAQABAAA=');
    const root = new FBXLoader(manager).parse(await response.arrayBuffer(), '');
    restoreBindPose(root);
    return { root, clips: root.animations };
  }
  if (ext === 'bvh') {
    const { skeleton, clip } = await new BVHLoader().loadAsync(url);
    const root = new THREE.Group();
    root.add(skeleton.bones[0]);
    return { root, clips: [clip] };
  }
  const loader = new GLTFLoader();
  let file;
  if (ext === 'glb') {
    const response = await fetch(url);
    if (!response.ok) throw new Error(`Motion file unavailable (${response.status})`);
    const bytes = await response.arrayBuffer();
    if (bytes.byteLength <= 128 * 1024 * 1024) assertSelfContainedGlb(bytes);
    file = await loader.parseAsync(bytes, '');
  } else {
    file = await loader.loadAsync(url);
  }
  return { root: file.scene, clips: file.animations };
}
