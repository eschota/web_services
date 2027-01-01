import * as THREE from 'three';

// Sura's authored atlas uses 16 rows per card. Use the actual strip edges as
// guides, preserving their skin influences. Each strand lifts gently away
// from a lock, then falls back toward it. No extra skeleton or texture pass.
export function addGroom(mesh) {
  const { index, attributes } = mesh.geometry;
  const { position, skinIndex, skinWeight, uv } = attributes;
  if (!mesh.isSkinnedMesh || !index || !uv || !skinIndex || !skinWeight || index.count % 90) return null;
  if (!mesh.userData.suraHair && !mesh.parent?.userData.suraHair) return null;
  let state = 3719;
  function random() {
    state = (Math.imul(state, 1664525) + 1013904223) >>> 0;
    return state / 4294967296;
  }
  const xyz = [], indices = [], joints = [], weights = [], colors = [];
  const head = new THREE.Vector3(-.001, 1.625, -.016);
  const point = new THREE.Vector3();
  const across = new THREE.Vector3();
  const previous = new THREE.Vector3();
  const normal = new THREE.Vector3();
  const tangent = new THREE.Vector3();
  const a = new THREE.Vector3();
  const b = new THREE.Vector3();
  for (let offset = 0; offset < index.count; offset += 90) {
    const first = index.getX(offset);
    if (uv.getY(first) > .012) continue;
    point.fromBufferAttribute(position, first);
    if (point.y < 1.595 || point.z < -.095) continue;
    const nearPart = Math.abs(point.x) < .023 && point.y > 1.684;
    const hairline = point.z > .035;
    if (!hairline && !nearPart && random() > .14) continue;
    const strands = nearPart || hairline ? 2 : 1;
    for (let strand = 0; strand < strands; strand++) {
      const fraction = random();
      const length = 5 + Math.floor(random() * 9);
      const lift = (.00055 + random() ** 2 * .0032) * (nearPart ? 1.25 : 1);
      const drift = (random() - .5) * .005;
      const rootExtension = (nearPart ? .010 : hairline ? .0065 : .002) * random();
      const width = .000105 + .000150 * random();
      const strandColor = .007 + random() ** 3 * .038;
      const base = xyz.length / 3;
      for (let row = 0; row <= length; row++) {
        // Each authored quad is represented by two triangles: a,d,c and a,b,d.
        const lane = offset + row * 6;
        const left = index.getX(lane);
        const right = index.getX(lane + 4);
        a.fromBufferAttribute(position, left);
        b.fromBufferAttribute(position, right);
        point.lerpVectors(a, b, fraction);
        across.subVectors(b, a).normalize();
        if (row === 0) {
          const nextA = new THREE.Vector3().fromBufferAttribute(position, index.getX(lane + 2));
          const nextB = new THREE.Vector3().fromBufferAttribute(position, index.getX(lane + 1));
          tangent.lerpVectors(nextA, nextB, fraction).sub(point).normalize();
        } else tangent.subVectors(point, previous).normalize();
        previous.copy(point);
        normal.subVectors(point, head);
        normal.y = Math.max(-.02, normal.y);
        normal.normalize();
        const t = row / length;
        const swell = Math.sin(Math.PI * t);
        point.addScaledVector(normal, .00055 + lift * swell)
          .addScaledVector(tangent, -rootExtension * (1 - t) ** 3)
          .addScaledVector(across, drift * swell);
        const taper = Math.min(1, .27 + 5 * t, (1 - t) * 3.1 + .07);
        const sample = fraction > .5 ? right : left;
        for (const side of [-1, 1]) {
          const half = width * taper * side;
          xyz.push(point.x + across.x * half, point.y + across.y * half, point.z + across.z * half);
          colors.push(strandColor, strandColor * .64, strandColor * .48);
          for (let k = 0; k < 4; k++) {
            joints.push(skinIndex.getComponent(sample, k));
            weights.push(skinWeight.getComponent(sample, k));
          }
        }
        if (row) {
          const i = base + row * 2;
          indices.push(i - 2, i - 1, i, i, i - 1, i + 1);
        }
      }
    }
  }
  if (!indices.length) return null;
  const geometry = new THREE.BufferGeometry();
  geometry.setIndex(indices);
  geometry.setAttribute('position', new THREE.Float32BufferAttribute(xyz, 3));
  geometry.setAttribute('color', new THREE.Float32BufferAttribute(colors, 3));
  geometry.setAttribute('skinIndex', new THREE.Uint16BufferAttribute(joints, 4));
  geometry.setAttribute('skinWeight', new THREE.Float32BufferAttribute(weights, 4));
  geometry.computeVertexNormals();
  const material = new THREE.MeshStandardMaterial({
    name: 'Sura · fine strands', vertexColors: true, side: THREE.DoubleSide, roughness: .80,
    transparent: true, opacity: .56, depthWrite: false, forceSinglePass: true,
  });
  const guide = new THREE.SkinnedMesh(geometry, material);
  guide.name = mesh.name + ' · Fine strands';
  guide.bind(mesh.skeleton, mesh.bindMatrix);
  guide.frustumCulled = false;
  guide.receiveShadow = true;
  mesh.add(guide);
  return guide;
}
