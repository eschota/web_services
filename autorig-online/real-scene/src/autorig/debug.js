import * as THREE from 'three';
import { nextPreviewMaterialMode, opaquePreviewOverrides } from './viewer-v3-contract.js';

// AutoRig viewer-v3's blue-to-red weight scale is also available per selected joint.
function weightColors(mesh, selectedBone) {
  const { skinIndex, skinWeight } = mesh.geometry.attributes;
  const selected = selectedBone ? mesh.skeleton.bones.findIndex(bone => bone.name === selectedBone) : -1;
  const colors = new Float32Array(skinWeight.count * 3);
  const color = new THREE.Color();
  for (let i = 0; i < skinWeight.count; i++) {
    let weight = 0;
    for (let slot = 0; slot < skinWeight.itemSize; slot++) {
      const value = skinWeight.getComponent(i, slot);
      if (!selectedBone) weight = Math.max(weight, value);
      else if (skinIndex.getComponent(i, slot) === selected) weight += value;
    }
    color.setHSL(.68 * (1 - Math.min(1, weight)), .9, .55).toArray(colors, 3 * i);
  }
  return new THREE.BufferAttribute(colors, 3);
}

export function rigDebug(root) {
  let helper;
  let state = { mode: 'off', bone: '', skeleton: false };
  const overrides = [];
  function restore() {
    for (const { mesh, original, geometry, preview } of overrides) {
      mesh.material = original;
      for (const material of preview) material.dispose();
      if (geometry) {
        mesh.geometry.dispose();
        mesh.geometry = geometry;
      }
    }
    overrides.length = 0;
  }
  function show(mode, bone) {
    restore();
    if (mode === 'off') return;
    const flags = nextPreviewMaterialMode({}, mode);
    root.traverse(mesh => {
      if (!mesh.isMesh) return;
      const original = mesh.material;
      const materials = Array.isArray(original) ? original : [original];
      let preview;
      let geometry;
      if (flags.weights) {
        if (!mesh.isSkinnedMesh || !mesh.geometry.attributes.skinWeight) return;
        geometry = mesh.geometry;
        mesh.geometry = geometry.clone();
        mesh.geometry.setAttribute('color', weightColors(mesh, bone));
        preview = [new THREE.MeshBasicMaterial({ vertexColors: true, toneMapped: false })];
      } else if (flags.opaque) {
        preview = materials.map(material => Object.assign(material.clone(), opaquePreviewOverrides()));
      } else if (mode === 'wireframe') {
        preview = [new THREE.MeshBasicMaterial({ color: 0x46e1b1, wireframe: true })];
      } else if (mode === 'normals') {
        preview = [new THREE.MeshNormalMaterial()];
      } else return;
      mesh.material = preview.length === 1 ? preview[0] : preview;
      overrides.push({ mesh, original, geometry, preview });
    });
  }
  return {
    set(options = {}) {
      const next = { ...state, ...options };
      if (next.skeleton && !helper) {
        helper = new THREE.SkeletonHelper(root);
        // SkeletonHelper normally belongs to a separate scene. Under the actor
        // its matrix must be identity to avoid applying the actor transform twice.
        helper.matrix = new THREE.Matrix4();
        helper.renderOrder = 999;
        helper.frustumCulled = false;
        helper.setColors(new THREE.Color(0x8be8ff), new THREE.Color(0x31d696));
        helper.name = 'AutoRig · Skeleton';
        helper.userData.editorOnly = true;
        root.add(helper);
      }
      if (helper) helper.visible = !!next.skeleton;
      if (state.mode !== next.mode || (next.mode === 'weights' && state.bone !== next.bone)) {
        show(next.mode, next.bone);
      }
      state = next;
    },
    dispose() {
      restore();
      if (helper) {
        helper.removeFromParent();
        helper.dispose();
      }
    },
  };
}
