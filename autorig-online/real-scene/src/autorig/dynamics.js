import * as THREE from 'three';

// The AutoRig hair lab's guide weights and squared tip falloff are applied after
// Three's skinning pass. Garment hems and hair bind to their own moving anchors.
const hair = /hair|braid|fringe|ponytail|bangs|ribbon|волос/i;
const cloth = /cloth|skirt|dress|shirt|blouse|coat|cape|frock|sleeve|scarf|jacket|tanktop|hoodie|юбк|плать/i;
const fixed = /scalp|cap[._ -]|haircap|cuff|hairwrap|clip|buckle|hair_cap|brow|lash|eyelid/i;

function spring(anchor) {
  return {
    anchor,
    velocity: new THREE.Vector3(),
    offset: new THREE.Vector3(),
    previous: null,
    previousVelocity: new THREE.Vector3(),
    spatial: new THREE.Vector3(),
    sway: { value: new THREE.Vector3() },
    clock: { value: 0 },
    strength: { value: 0 },
  };
}

function decorate(source, mesh, state, kind) {
  const material = source.clone();
  material.onBeforeCompile = source.onBeforeCompile;
  const geometry = mesh.geometry;
  if (!geometry.boundingBox) geometry.computeBoundingBox();
  const bounds = geometry.boundingBox;
  const extent = Math.max(.0001, bounds.max.y - bounds.min.y);
  const scale = new THREE.Vector3();
  mesh.getWorldScale(scale);
  const invScale = 1 / Math.max(.001, scale.y);
  const wind = kind === 'hair' ? .0065 : .002;
  const compile = material.onBeforeCompile;
  material.onBeforeCompile = (shader, renderer) => {
    compile.call(material, shader, renderer);
    Object.assign(shader.uniforms, {
      rsSway: state.sway,
      rsTime: state.clock,
      rsStrength: state.strength,
      rsYTop: { value: bounds.max.y },
      rsInvHeight: { value: 1 / extent },
      rsUnit: { value: invScale },
      rsWind: { value: wind },
    });
    shader.vertexShader = `
      uniform vec3 rsSway;
      uniform float rsTime, rsStrength, rsYTop, rsInvHeight, rsUnit, rsWind;
      ` + shader.vertexShader.replace('#include <skinning_vertex>', `
        #include <skinning_vertex>
        float rsWeight = smoothstep(0.10, 1.0, (rsYTop - position.y) * rsInvHeight);
        float rsPhase = dot(position.xz, vec2(12.1, 7.9)) * rsInvHeight;
        float rsWave = sin(rsTime * 2.7 + rsPhase + position.y * rsInvHeight * 2.1);
        vec3 rsOffset = rsSway + vec3(.7, .05, .35) * (rsWave * rsWind);
        transformed += rsOffset * (rsUnit * rsStrength * rsWeight * rsWeight);
      `);
  };
  material.customProgramCacheKey = () => source.customProgramCacheKey() + ':real-scene-secondary-v2:' + kind;
  return material;
}

function step(state, delta, at, active, stiffness) {
  state.strength.value = active ? 1 : 0;
  state.clock.value = at;
  if (!active || !state.anchor || delta <= 0 || delta > .15) {
    state.previous = null;
    state.velocity.setScalar(0);
    state.offset.setScalar(0);
    state.sway.value.setScalar(0);
    state.previousVelocity.setScalar(0);
    return;
  }
  const position = state.anchor.getWorldPosition(state.spatial);
  if (!state.previous) state.previous = position.clone();
  const velocity = position.clone().sub(state.previous).divideScalar(delta).clampLength(0, 5);
  state.previous.copy(position);
  const impulse = velocity.clone().sub(state.previousVelocity).clampLength(0, 1.7);
  state.previousVelocity.copy(velocity);
  state.velocity.addScaledVector(impulse, -.20);
  const steps = Math.ceil(delta * 90);
  const dt = delta / steps;
  for (let i = 0; i < steps; i++) {
    state.velocity.addScaledVector(state.offset, -stiffness * dt).multiplyScalar(Math.exp(-13 * dt));
    state.offset.addScaledVector(state.velocity, dt).clampLength(0, .035);
  }
  state.sway.value.copy(state.offset);
  state.sway.value.y *= .25;
}

export function secondaryMotion(rig) {
  const states = {
    hair: spring(rig.joints.get('head')?.node),
    cloth: spring(rig.joints.get('hips')?.node),
  };
  const settings = { hair: true, cloth: true };
  const modified = [];
  const counts = { hair: 0, cloth: 0 };
  rig.root.traverse(mesh => {
    if (!mesh.isMesh || !mesh.geometry?.attributes.position) return;
    const source = mesh.material;
    const originals = Array.isArray(source) ? source : [source];
    const materials = originals.map(material => {
      if (!material) return material;
      const name = mesh.name + ' ' + material.name;
      if (fixed.test(name)) return material;
      const kind = hair.test(name) ? 'hair' : cloth.test(name) ? 'cloth' : null;
      if (!kind) return material;
      counts[kind]++;
      return decorate(material, mesh, states[kind], kind);
    });
    if (materials.some((item, i) => item !== originals[i])) {
      mesh.material = Array.isArray(source) ? materials : materials[0];
      modified.push({ mesh, originals, materials, source });
    }
  });
  let clock = 0;
  return {
    counts,
    set(options = {}) {
      Object.assign(settings, options);
      for (const kind of ['hair', 'cloth']) {
        states[kind].strength.value = settings[kind] ? 1 : 0;
      }
    },
    update(delta, absoluteTime) {
      if (!modified.length) return;
      const elapsed = Number.isFinite(delta) ? delta : 0;
      clock = Number.isFinite(absoluteTime) ? absoluteTime : clock + Math.max(elapsed, 0);
      if (counts.hair) step(states.hair, elapsed, clock, settings.hair, 135);
      if (counts.cloth) step(states.cloth, elapsed, clock, settings.cloth, 195);
      const inverse = rig.root.getWorldQuaternion(new THREE.Quaternion()).invert();
      states.hair.sway.value.applyQuaternion(inverse);
      states.cloth.sway.value.applyQuaternion(inverse);
    },
    dispose() {
      for (const { mesh, originals, materials, source } of modified) {
        mesh.material = source;
        materials.forEach((material, i) => { if (material !== originals[i]) material.dispose(); });
      }
    },
  };
}
