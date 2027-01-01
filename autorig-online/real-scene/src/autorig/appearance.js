import * as THREE from 'three';

// The Sura atlas runs root-to-tip in V. The skinned tangent frame follows
// each card, so this two-lobe fiber response moves with its wearer and lights.
const fiberLighting = /* glsl */ `
  #if defined(USE_MAP) && defined(USE_NORMALMAP_TANGENTSPACE) && !defined(FLAT_SHADED)
    vec3 rsTangent = tbn[1] * inversesqrt(max(dot(tbn[1], tbn[1]), 0.0001));
    vec3 rsEye = normalize(vViewPosition);
    float rsFiberTone = saturate(sqrt(max(diffuseColor.r, 0.0)) * 5.0);
    float rsVariation = (rsFiberTone - 0.45) * 0.24;
    vec3 rsT1 = normalize(rsTangent + normal * (0.095 + rsVariation));
    vec3 rsT2 = normalize(rsTangent - normal * (0.16 - rsVariation));
    float rsFacing = abs(dot(rsEye, normal));
    vec3 rsSpec = vec3(0.0);
    #if NUM_DIR_LIGHTS > 0
      for (int i = 0; i < NUM_DIR_LIGHTS; ++i) {
        vec3 rsL = directionalLights[i].direction;
        vec3 rsH = normalize(rsEye + rsL);
        float rsShiftA = dot(rsT1, rsH);
        float rsShiftB = dot(rsT2, rsH);
        float rsPrimary = pow(max(0.0, 1.0 - rsShiftA * rsShiftA), 46.0);
        float rsSecondary = pow(max(0.0, 1.0 - rsShiftB * rsShiftB), 13.0);
        float rsBack = smoothstep(-0.22, 0.65, -dot(rsL, rsEye));
        float rsGrazing = pow(1.0 - rsFacing, 2.0);
        float rsVisibility = smoothstep(-0.15, 0.65, dot(normal, rsL));
        vec3 rsResponse = 0.018 * rsPrimary * vec3(1.0, 0.92, 0.85)
                        + 0.021 * rsSecondary * vec3(1.0, 0.66, 0.44);
        rsSpec += directionalLights[i].color * (rsVisibility * rsResponse
              + vec3(0.030, 0.018, 0.011) * rsBack * rsGrazing);
      }
    #endif
    float rsFresnel = pow(1.0 - rsFacing, 2.4);
    float rsRootFade = smoothstep(0.004, 0.18, vMapUv.y);
    outgoingLight += (0.20 + 0.80 * rsFiberTone) * rsSpec * rsRootFade;
    outgoingLight += vec3(0.009, 0.006, 0.005) * rsFresnel * rsFiberTone * rsRootFade;
    outgoingLight *= mix(0.77, 1.0, rsRootFade);
  #endif
  #include <opaque_fragment>
`;

export function configureAppearance(material) {
  if (material.name === 'Hair' && material.map) {
    material.side = THREE.DoubleSide;
    material.transparent = false;
    material.depthWrite = true;
    material.alphaTest = .32;
    material.alphaToCoverage = true;
    material.map.anisotropy = 8;
    material.map.minFilter = THREE.LinearMipmapLinearFilter;
    material.color.multiplyScalar(1.72);
    material.normalScale?.setScalar(.60);
    material.roughness = .64;
    if (material.isMeshPhysicalMaterial) {
      material.specularIntensity = .29;
      material.anisotropy = .52;
      material.anisotropyRotation = Math.PI / 2;
    }
    const previous = material.onBeforeCompile;
    material.onBeforeCompile = function(shader, renderer) {
      previous.call(this, shader, renderer);
      shader.fragmentShader = shader.fragmentShader
        .replace('vec3 outgoingLight = totalDiffuse + totalSpecular + totalEmissiveRadiance;',
          'vec3 outgoingLight = totalDiffuse + 0.029 * totalSpecular / (totalSpecular + 0.037) + totalEmissiveRadiance;')
        .replace('#include <opaque_fragment>', fiberLighting);
    };
  } else if (material.name === 'Hair_Scalp') {
    material.color.setRGB(.016, .009, .0065);
    material.roughness = .72;
    material.metalness = 0;
  } else if (material.name.startsWith('Sura_Eye_')) {
    material.roughness = .24;
    material.metalness = 0;
    if (material.isMeshPhysicalMaterial) {
      material.specularIntensity = .65;
      material.clearcoat = .24;
      material.clearcoatRoughness = .15;
    }
  } else if (material.name === 'Eyelashes') {
    material.alphaTest = .4;
    material.alphaToCoverage = true;
    material.roughness = .79;
  }
  return material;
}
