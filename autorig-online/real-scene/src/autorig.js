import { motionRig, readAnimation, prepareClip, snapshotRig } from './autorig/retarget.js';
import { secondaryMotion } from './autorig/dynamics.js';
import { rigDebug } from './autorig/debug.js';

let bundled;

function releaseSource(root) {
  const materials = new Set();
  const textures = new Set();
  const renderables = [];
  root.traverse(node => {
    if (!node.isMesh) return;
    renderables.push(node);
    node.geometry.dispose();
    for (const material of Array.isArray(node.material) ? node.material : [node.material]) {
      if (!material) continue;
      materials.add(material);
      for (const value of Object.values(material)) if (value?.isTexture) textures.add(value);
    }
  });
  for (const material of materials) material.dispose();
  for (const texture of textures) texture.dispose();
  for (const node of renderables) {
    node.skeleton?.dispose();
    node.removeFromParent();
  }
}

function library() {
  if (!bundled) {
    const base = import.meta.env?.BASE_URL || '/scene/';
    bundled = readAnimation(base + 'autorig/motions.glb', 'motions.glb')
      .then(({ root, clips }) => ({ rig: snapshotRig(root), clips }))
      .catch(error => {
        bundled = undefined;
        throw error;
      });
  }
  return bundled;
}

function clipName(value) {
  return value.toLowerCase().trim().replace(/[^\p{L}\p{N}]+/gu, '-').replace(/^-|-$/g, '');
}

export async function createActor(group, animations = group.animations || []) {
  const rig = snapshotRig(group);
  const debug = rigDebug(group);
  const motion = secondaryMotion(rig);
  const clips = [];
  const channels = new Map();
  const morphs = [...rig.morphMeshes.values()].map(mesh => ({
    mesh, rest: mesh.morphTargetInfluences.slice(),
  }));
  let disposed = false;
  let lastTime = null;
  let lastClip = null;
  let time = 0;
  let resetSecondary = true;

  function install(source, list, id, filename = '') {
    const pending = [];
    for (const [i, clip] of list.entries()) {
      const entry = prepareClip(clip, source, rig, source === rig);
      if (!entry) continue;
      const name = clip.name || filename.replace(/\.[^.]+$/, '') || 'Take ' + (i + 1);
      const key = id === 'autorig' ? id + ':' + clipName(name) : i === 0 ? id : id + ':' + i;
      const descriptor = { id: key, name, duration: clip.duration, mappedBones: entry.mapped };
      pending.push({ descriptor, entry });
    }
    for (const { descriptor, entry } of pending) {
      channels.set(descriptor.id, entry);
      const current = clips.findIndex(c => c.id === descriptor.id);
      if (current === -1) clips.push(descriptor);
      else clips[current] = descriptor;
    }
    return pending.map(item => item.descriptor);
  }

  if (animations.length) install(rig, animations, 'embedded');
  if (rig.bones.length) {
    try {
      const builtins = await library();
      install(builtins.rig, builtins.clips, 'autorig');
    } catch (error) {
      console.warn('AutoRig bundled motion library could not be loaded:', error);
    }
  }

  function rest() {
    for (const { node, position, rotation, scale } of rig.bones) {
      node.position.copy(position);
      node.quaternion.copy(rotation);
      node.scale.copy(scale);
    }
    for (const { mesh, rest: values } of morphs) {
      for (let i = 0; i < values.length; i++) mesh.morphTargetInfluences[i] = values[i];
    }
  }

  return {
    clips,
    bones: rig.named.map(item => item.node),
    dynamics: motion.counts,
    async addClip(url, filename, id = 'motion:' + clipName(filename)) {
      const file = await readAnimation(url, filename);
      try {
        if (disposed) throw new Error('Actor has been removed.');
        if (!file.clips.length) throw new Error('This file contains no animations.');
        const imported = install(motionRig(file), file.clips, id, filename);
        if (!imported.length) throw new Error('No animation tracks match this character’s skeleton.');
        return imported;
      } finally {
        releaseSource(file.root);
      }
    },
    evaluate(clipId, seconds = 0, options = {}) {
      if (disposed) return false;
      rest();
      time = Number.isFinite(seconds) ? seconds : 0;
      resetSecondary = lastClip !== clipId || lastTime === null || time < lastTime || time - lastTime > .16;
      lastTime = time;
      lastClip = clipId;
      const selected = channels.get(clipId);
      if (selected) selected.apply(time, options);
      group.updateWorldMatrix(true, true);
      return !!selected;
    },
    setDebug: debug.set,
    setDynamics: motion.set,
    updateDynamics(dt, absoluteTime) {
      motion.update(resetSecondary ? 0 : dt, absoluteTime ?? time);
      resetSecondary = false;
    },
    dispose() {
      if (disposed) return;
      disposed = true;
      debug.dispose();
      motion.dispose();
      channels.clear();
      clips.length = 0;
    },
  };
}
