import * as THREE from 'three';
import { motionRig, prepareClip, readAnimation, snapshotRig } from './autorig/retarget.js';

const { clamp, smootherstep, degToRad } = THREE.MathUtils;
const axisX = new THREE.Vector3(1, 0, 0);
const axisY = new THREE.Vector3(0, 1, 0);
const startFlight = 139;
const endFlight = 353;
export const KICK_HOLD_START = 177;
export const KICK_HOLD_END = 324;
export const KICK_IMPACT_FRAME = 250;
let library;

// Cubic Hermite ramps match position and velocity at each splice.
function ramp(frame, f0, f1, a, b, speedA, speedB) {
  const t = clamp((frame - f0) / (f1 - f0), 0, 1);
  const u = 1 - t;
  return a * (1 + 2*t) * u*u + b * (1 + 2*u) * t*t
    + (speedA * u*u*t - speedB * t*t*u) * (f1 - f0);
}

function phase(frame) {
  // Keep the original run, take-off, landing and recovery curves. Join them
  // directly to the apex so the orbit never samples a moving source frame.
  // Values and tangents at 150 and 330 are from the authored take. They
  // preserve the pose on either side of the orbit and its original endpoints.
  const launchPhase = .13896890440942755, launchRate = .013729803367557025;
  const recoveryPhase = .6280182151188218, recoveryRate = .014035680763191394;
  if (frame <= 150) return ramp(frame, startFlight, 150, 0, launchPhase, .011, launchRate);
  if (frame < KICK_HOLD_START) {
    return ramp(frame, 150, KICK_HOLD_START, launchPhase, .5, launchRate, 0);
  }
  if (frame <= KICK_HOLD_END) return .5;
  if (frame < 330) return ramp(frame, KICK_HOLD_END, 330, .5, recoveryPhase, 0, recoveryRate);
  return ramp(frame, 330, endFlight, recoveryPhase, 1, recoveryRate, .014);
}

export function kickHeld(frame) {
  return frame >= KICK_HOLD_START && frame <= KICK_HOLD_END;
}

// Secondary motion follows the moving action, not the orbit camera's clock.
// Advance the elapsed clock continuously, with zero slope at both hold edges.
export function kickMotionFrame(frame) {
  const entry = KICK_HOLD_START - 10;
  const exit = KICK_HOLD_END + 6;
  const held = KICK_HOLD_START - 5;
  if (frame <= entry) return frame;
  if (frame < KICK_HOLD_START) return ramp(frame, entry, KICK_HOLD_START, entry, held, 1, 0);
  if (frame <= KICK_HOLD_END) return held;
  if (frame < exit) return ramp(frame, KICK_HOLD_END, exit, held, held + 3, 0, 1);
  return held + 3 + frame - exit;
}

// Camera keys always keep their own scene time. Actor transform and joint
// overrides share a single sample at the impact, even after a clip restart.
export function kickClock(frame, start = 1, speed = 1) {
  const local = 1 + (frame - start) * speed;
  const frozen = kickHeld(local);
  let tracks = local;
  if (frozen) tracks = KICK_IMPACT_FRAME;
  else if (local > 150 && local < KICK_HOLD_START) {
    tracks = ramp(local, 150, KICK_HOLD_START, 150, KICK_IMPACT_FRAME, 1, 0);
  } else if (local > KICK_HOLD_END && local < 330) {
    tracks = ramp(local, KICK_HOLD_END, 330, KICK_IMPACT_FRAME, 330, 0, 1);
  }
  return {
    local, frozen,
    tracks: speed ? start + (tracks - 1) / speed : frame,
    effects: speed ? start + (kickMotionFrame(local) - 1) / speed : start,
  };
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
    const frame = kickHeld(value) ? KICK_IMPACT_FRAME : clamp(value, 1, 450);
    const u = phase(frame);
    const position = kickPosition(frame);
    const jump = smootherstep(frame, 96, 131);
    const strike = smootherstep(u, .02, .36) * (1 - smootherstep(u, .66, .98));
    const guard = smootherstep(frame, 354, 407);
    actor.evaluate(null, (kickMotionFrame(frame) - 1) / 30);
    if (jump < 1) blend('Running', (11 + (frame - 1) * .214) % 19 / 30, 1);
    if (jump > 0 && guard < 1) {
      const jumpFrame = frame < startFlight ? 7 + 16 * (frame - 96) / (startFlight - 96)
        : frame < endFlight ? 23 + 13 * u : 36 + (frame - endFlight) * .66;
      blend('Jump_forward', jumpFrame / 30, jump);
    }
    // The recorded strike's frame 35.65 is the left-foot extension.
    // During the orbit the source clock is exactly stationary.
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
    // Direct pose exporters may sample this controller without the editor.
    // Clear momentum inherited from a previous seek in that path as well.
    if (kickHeld(frame)) actor.updateDynamics(0, (kickMotionFrame(frame) - 1) / 30);
  }
  return { evaluate, hips: hips.node, foot };
}
