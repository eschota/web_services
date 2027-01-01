import * as THREE from 'three';
import { motionRig, prepareClip, readAnimation, snapshotRig } from './autorig/retarget.js';

const { clamp, smootherstep, degToRad } = THREE.MathUtils;
const axisX = new THREE.Vector3(1, 0, 0);
const axisY = new THREE.Vector3(0, 1, 0);
const startFlight = 139;
const endFlight = 353;
const impact = 250.5;
const slowRate = .003;
let library;

// Cubic Hermite time ramps match the derivatives at both cuts into bullet time.
function ramp(frame, f0, f1, a, b, speedA, speedB) {
  const t = clamp((frame - f0) / (f1 - f0), 0, 1);
  const u = 1 - t;
  return a * (1 + 2*t) * u*u + b * (1 + 2*u) * t*t
    + (speedA * u*u*t - speedB * t*t*u) * (f1 - f0);
}

function phase(frame) {
  const rate = slowRate / 24;
  if (frame < 186) return ramp(frame, startFlight, 186, 0, .5 - 64.5*rate, .011, rate);
  if (frame <= 315) return .5 + (frame - impact) * rate;
  return ramp(frame, 315, endFlight, .5 + 64.5*rate, 1, rate, .014);
}

export function kickPosition(frame) {
  const u = phase(frame);
  const z = frame < startFlight
    ? ramp(frame, 1, startFlight, -4.6, -.95, .023, .024)
    : frame <= endFlight ? -.95 + 2.34*u
    : ramp(frame, endFlight, 450, 1.39, 1.8, .012, 0);
  return new THREE.Vector3(0, .93 + .575 * 4 * u * (1 - u), z);
}

async function motions() {
  if (!library) {
    const url = (import.meta.env?.BASE_URL || '/scene/') + 'motion/flying-kick.glb';
    library = readAnimation(url, 'flying-kick.glb').then(file => ({
      source: motionRig(file), clips: file.clips,
    })).catch(error => { library = null; throw error; });
  }
  return library;
}

export async function createKick(root, actor) {
  const { source, clips } = await motions();
  actor.evaluate(null, 0);
  const target = snapshotRig(root);
  const actions = new Map(clips.map(clip => [clip.name, prepareClip(clip, source, target)]));
  const required = ['hips', 'rightupleg', 'rightleg', 'rightfoot', 'leftfoot'];
  if (required.some(key => !target.joints.has(key)) || [...actions.values()].some(clip => !clip)) {
    throw new Error('Flying kick needs a humanoid skeleton with hips, legs and feet.');
  }
  const hips = target.joints.get('hips');
  const foot = target.joints.get('leftfoot').node;
  const pose = target.bones.map(() => new THREE.Quaternion());
  const actionOptions = { loop: false, inPlace: true, retarget: true };
  const referenceHeight = target.leg / .785;
  const rootInverse = new THREE.Matrix4();
  const parentInverse = new THREE.Matrix4();
  const point = new THREE.Vector3();
  const groundCache = new Map();
  const probes = [];
  root.traverse(mesh => {
    if (!mesh.isSkinnedMesh || !(mesh.userData.suraSkin || /^(Body|Sura_Body)/i.test(mesh.material?.name || mesh.name))) return;
    const positions = mesh.geometry.getAttribute('position');
    const samples = [];
    for (let i = 0; i < positions.count; i += 4) {
      if (positions.getY(i) < .18) samples.push(i);
    }
    if (samples.length) probes.push([mesh, samples]);
  });

  function blend(name, seconds, amount) {
    if (amount <= 0) return;
    if (amount < 1) target.bones.forEach((joint, i) => pose[i].copy(joint.node.quaternion));
    const previous = hips.node.position.clone();
    actions.get(name).apply(seconds, actionOptions);
    if (amount < 1) {
      target.bones.forEach((joint, i) => joint.node.quaternion.slerp(pose[i], 1 - amount));
      hips.node.position.lerp(previous, 1 - amount);
    }
  }

  function orient(name, delta, amount) {
    const joint = target.joints.get(name);
    if (!joint || !amount) return;
    const orientation = delta.multiply(joint.parentRotation).multiply(joint.rotation);
    const world = root.getWorldQuaternion(new THREE.Quaternion()).multiply(orientation);
    const parent = joint.node.parent.getWorldQuaternion(new THREE.Quaternion()).invert();
    joint.node.quaternion.slerp(parent.multiply(world), amount);
    joint.node.updateWorldMatrix(false, false);
  }

  function aimJoint(name, pitch, yaw, amount) {
    orient(name, new THREE.Quaternion().setFromAxisAngle(axisY, degToRad(yaw))
      .multiply(new THREE.Quaternion().setFromAxisAngle(axisX, degToRad(pitch))), amount);
  }

  function aimLimb(name, endName, direction, amount) {
    const joint = target.joints.get(name);
    const end = target.joints.get(endName);
    if (!joint || !end || !amount) return;
    const rest = end.restPosition.clone().sub(joint.restPosition).normalize();
    orient(name, new THREE.Quaternion().setFromUnitVectors(rest, direction.normalize()), amount);
  }

  function fightingHands(strike, guard) {
    // The ARP source contains mitten hands. Close Sura's individual fingers
    // and raise her non-striking side to guard the cheek through the jump.
    const raised = new THREE.Vector3(.12, .15, .14);
    aimLimb('rightarm', 'rightforearm', new THREE.Vector3(-.045, -.125, .105), strike);
    aimLimb('rightforearm', 'righthand', raised, strike);
    aimLimb('righthand', 'righthandmiddle1', raised, strike);
    aimLimb('leftarm', 'leftforearm', new THREE.Vector3(.13, -.088, -.078), strike);
    aimLimb('leftforearm', 'lefthand', new THREE.Vector3(.076, -.175, .075), strike);
    const grip = .44 + .56 * Math.max(strike, guard);
    for (const side of ['left', 'right']) {
      for (const digit of ['index', 'middle', 'ring', 'pinky', 'thumb']) {
        const bend = digit === 'thumb' ? [22, 24, 19] : [52, 77, 55];
        for (let i = 0; i < 3; i++) {
          const joint = target.joints.get(side + 'hand' + digit + (i + 1));
          if (joint) joint.node.rotateX(-degToRad(bend[i] * grip));
        }
      }
    }
  }

  function contact(frame) {
    if (groundCache.has(frame)) return groundCache.get(frame);
    let bottom = Infinity;
    for (const [mesh, indices] of probes) {
      const positions = mesh.geometry.getAttribute('position');
      const transform = new THREE.Matrix4().multiplyMatrices(rootInverse, mesh.matrixWorld);
      const original = mesh.bindMatrixInverse.clone();
      mesh.bindMatrixInverse.copy(mesh.matrixWorld).invert();
      for (const i of indices) {
        point.fromBufferAttribute(positions, i);
        mesh.applyBoneTransform(i, point).applyMatrix4(transform);
        bottom = Math.min(bottom, point.y);
      }
      mesh.bindMatrixInverse.copy(original);
    }
    if (!Number.isFinite(bottom)) {
      for (const key of ['leftfoot', 'rightfoot', 'lefttoebase', 'righttoebase']) {
        const joint = target.joints.get(key);
        if (!joint) continue;
        joint.node.getWorldPosition(point).applyMatrix4(rootInverse);
        const pad = key.endsWith('foot') ? .072 : .026;
        bottom = Math.min(bottom, point.y - pad * referenceHeight);
      }
    }
    if (Number.isInteger(frame)) groundCache.set(frame, bottom);
    return bottom;
  }

  function evaluate(value) {
    const frame = clamp(value, 1, 450);
    const u = phase(frame);
    const position = kickPosition(frame);
    const jump = smootherstep(frame, 96, 131);
    const strike = smootherstep(u, .02, .36) * (1 - smootherstep(u, .66, .98));
    const guard = smootherstep(frame, 354, 407);
    actor.evaluate(null, (frame - 1) / 30);
    if (jump < 1) blend('Running', (11 + (frame - 1) * .214) % 19 / 30, 1);
    if (jump > 0 && guard < 1) {
      const jumpFrame = frame < startFlight ? 7 + 16 * (frame - 96) / (startFlight - 96)
        : frame < endFlight ? 23 + 13 * u : 36 + (frame - endFlight) * .66;
      blend('Jump_forward', jumpFrame / 30, jump);
    }
    // The recorded strike's frame 35.65 is the left-foot extension.
    // Between 186 and 315 only 0.387 source frames elapse at 30 fps.
    blend('Kicking', (35.65 + 24 * (u - .5)) / 30, strike);
    blend('Idle_combat_stance', (frame - 354) / 30, guard);
    root.updateWorldMatrix(true, true);
    rootInverse.copy(root.matrixWorld).invert();
    // The grounded kick becomes an airborne kick by folding the trailing leg.
    const tuck = smootherstep(u, 0, .31) * (1 - smootherstep(u, .71, 1));
    aimJoint('rightupleg', -27, -14, tuck);
    aimJoint('rightleg', 93, 10, tuck);
    aimJoint('rightfoot', 103, 12, tuck);
    aimJoint('righttoebase', 103, 12, tuck);
    fightingHands(strike, guard);
    root.updateWorldMatrix(true, true);
    const current = hips.node.getWorldPosition(new THREE.Vector3()).applyMatrix4(rootInverse);
    const airborne = smootherstep(u, 0, .10) * (1 - smootherstep(u, .90, 1));
    const grounded = airborne === 1 ? 0 : current.y - contact(frame);
    const height = THREE.MathUtils.lerp(grounded, .93 * referenceHeight, airborne);
    position.y = height + (position.y - .93) * referenceHeight;
    position.x = current.x;
    parentInverse.copy(hips.node.parent.matrixWorld).invert();
    hips.node.position.copy(position).applyMatrix4(root.matrixWorld).applyMatrix4(parentInverse);
    root.updateWorldMatrix(true, true);
  }
  return { evaluate, hips: hips.node, foot };
}
