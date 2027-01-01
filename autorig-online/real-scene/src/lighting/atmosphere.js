// Real Volumetric's Cathedral medium, evaluated in the Three.js camera and light frames.
// Reconstruct the view ray from the scene depth, then integrate density only up to the first surface.
export const quadVertex = /* glsl */ `
varying vec2 screenUV;
void main() {
    screenUV = position.xy * .5 + .5;
    gl_Position = vec4(position.xy, 0., 1.);
}
`

export const atmosphereFragment = /* glsl */ `
#include <packing>
varying vec2 screenUV;
uniform sampler2D zBuffer;
uniform sampler2D sunMap;
uniform mat4 clipToWorld;
uniform mat4 worldToChurch;
uniform mat4 worldToSun;
uniform vec3 eyePosition;
uniform float density;
uniform float strength;
uniform float clock;
uniform bool cathedral;
uniform bool shadowed;
uniform bool ortho;

float pixelNoise(vec2 p) {
    uvec2 xy = uvec2(p);
    uint seed = xy.x + 65537u * xy.y;
    seed ^= seed >> 16;
    seed *= 0x7feb352du;
    seed ^= seed >> 15;
    seed *= 0x846ca68bu;
    seed ^= seed >> 16;
    return float(seed & 0x00ffffffu) / 16777216.;
}

float basilicaWindow(vec2 p, vec2 size) {
    vec2 q = p / size;
    float sides = 1.0 - smoothstep(.89, 1.035, abs(q.x));
    float top = 1.0 - smoothstep(.88, 1.06, q.y + .37 * q.x * q.x);
    float bottom = smoothstep(-1.04, -.85, q.y);
    float lead = smoothstep(.014, .061, abs(q.x));
    lead *= .55 + .45 * smoothstep(.012, .054, abs(abs(q.x) - .49));
    lead *= .65 + .35 * smoothstep(.013, .062, abs(q.y - .1));
    return sides * top * bottom * (.22 + .78 * lead);
}

float occlusion(vec3 world) {
    if (!shadowed) return 1.;
    vec3 uv = (worldToSun * vec4(world, 1.)).xyz;
    if (any(lessThan(uv, vec3(0.))) || any(greaterThan(uv, vec3(1.)))) return 1.;
    float depth = unpackRGBAToDepth(textureLod(sunMap, uv.xy, 0.));
    return mix(.12, 1., smoothstep(-.001, .001, depth - uv.z));
}

vec3 fromDepth(vec2 xy, float d) {
    vec4 pos = clipToWorld * vec4(xy * 2. - 1., d * 2. - 1., 1.);
    return pos.xyz / pos.w;
}

void main() {
    float depth = texture2D(zBuffer, screenUV).r;
    vec3 end = fromDepth(screenUV, depth);
    vec3 origin = ortho ? fromDepth(screenUV, 0.) : eyePosition;
    vec3 path = end - origin;
    float dist = length(path);
    vec3 direction = path / max(.0001, dist);
    float reach = min(dist, 53.);
    float stepSize = max(0., reach - .36) / float(STEPS);
    float jitter = mix(.5, pixelNoise(gl_FragCoord.xy), smoothstep(2., 16., reach));
    float d = .36 + stepSize * jitter;
    vec3 sum = vec3(0.);
    float transmission = 1.;
    vec3 toWindow = normalize(vec3(-9.25, 9.28, -3.72));
    vec3 localDirection = normalize((worldToChurch * vec4(direction, 0.)).xyz);
    float angle = dot(localDirection, toWindow);
    // A forward lobe with a small isotropic component, like the source scene's dusty interior.
    float g = .72;
    float phase = (1. - g * g) / pow(max(.001, 1. + g * g - 2. * g * angle), 1.5);
    float radiance = .94 + .52 * min(phase, 4.);
    for (int i = 0; i < STEPS; i++) {
        vec3 world = origin + direction * d;
        vec3 p = (worldToChurch * vec4(world, 1.)).xyz;
        float cloud = .87 + .11 * sin(dot(p, vec3(1.31, .76, .6)) + clock * .09)
                        + .085 * sin(dot(p, vec3(2.71, -.76, 1.5)) - clock * .13);
        float local = density * cloud * exp(-.045 * max(p.y - 1., 0.));
        float absorbed = 1. - exp(-stepSize * local);
        vec3 incoming = vec3(.039, .061, .107);
        if (cathedral && strength > .0001) {
            float sideDist = p.x + 9.25;
            vec2 hit = p.zy + sideDist * vec2(-.402, 1.003);
            hit.x = mod(hit.x + 4.42 + 3., 6.) - 3.;
            hit.y -= 10.9;
            float side = basilicaWindow(hit, vec2(1.86, 3.425));
            // Stone transoms break each falling ribbon into broad shafts.
            float arch = hit.y + hit.x * .12;
            float lobe = exp(-pow(abs(arch - .76) / .37, 2.));
            lobe += .72 * exp(-pow(abs(arch + 1.15) / .20, 2.));
            lobe += .64 * exp(-pow(abs(arch - 2.61) / .17, 2.));
            lobe += .65 * exp(-pow(abs(arch - .06) / .12, 2.));
            side *= .095 + 4.6 * lobe;
            float apseDist = p.z + 7.67;
            vec2 aperture = p.xy + apseDist * vec2(.265, 1.12);
            aperture.y -= 10.25;
            float backLight = basilicaWindow(aperture, vec2(4.8, 5.25));
            float inside = smoothstep(-.2, .5, sideDist) * smoothstep(-.2, .5, apseDist);
            float shafts = side * occlusion(world) * radiance;
            float attenuation = 1. - .42 * smoothstep(5., 22., d);
            incoming += vec3(1., .715, .37) * min(shafts, 4.5) * strength * inside * attenuation;
            incoming += vec3(.042, .078, .16) * backLight * strength * inside;
        }
        sum += transmission * absorbed * incoming;
        transmission *= 1. - absorbed;
        d += stepSize;
    }
    if (depth > .999999) sum *= .5;
    gl_FragColor = vec4(sum, min(1., dist / 54.));
}
`

// The centre sample also stores the linear ray depth. Restrict the blur to
// neighbours on the same surface so background shafts stay behind a face.
export const volumeFilterFragment = /* glsl */ `
varying vec2 screenUV;
uniform sampler2D sourceVolume;
uniform vec2 fogPixel;
void main() {
    vec4 center = texture2D(sourceVolume, screenUV);
    vec3 color = center.rgb;
    float weight = 1.;
    for (int j = -2; j <= 2; j++) {
        for (int i = -2; i <= 2; i++) {
            if (i == 0 && j == 0) continue;
            vec2 cell = vec2(float(i), float(j));
            vec4 neighbor = textureLod(sourceVolume, screenUV + fogPixel * cell, 0.);
            float dz = abs(center.a - neighbor.a);
            float w = exp(-.30 * dot(cell, cell)) / (1. + dz * dz * 12000.);
            color += w * neighbor.rgb;
            weight += w;
        }
    }
    gl_FragColor = vec4(color / weight, center.a);
}
`

export const brightFragment = /* glsl */ `
uniform sampler2D beauty;
uniform vec2 offset;
uniform float threshold;
varying vec2 screenUV;
void main() {
    vec3 a = texture2D(beauty, screenUV + offset).rgb;
    vec3 b = texture2D(beauty, screenUV - offset).rgb;
    vec3 c = texture2D(beauty, screenUV + offset * vec2(-1., 1.)).rgb;
    vec3 d = texture2D(beauty, screenUV + offset * vec2(1., -1.)).rgb;
    vec3 rgb = (a + b + c + d) * .25;
    float peak = max(rgb.r, max(rgb.g, rgb.b));
    float soft = clamp((peak - threshold + .35) / .70, 0., 1.);
    gl_FragColor = vec4(min(rgb, vec3(7.)) * soft * soft, 1.);
}
`

export const presentFragment = /* glsl */ `
#include <common>
#include <dithering_pars_fragment>
varying vec2 screenUV;
uniform sampler2D beauty;
uniform sampler2D zBuffer;
uniform sampler2D atmosphere;
uniform sampler2D highlights;
uniform float fogDensity;
uniform float glow;
uniform vec2 pixel;
uniform vec2 fogPixel;
uniform mat4 clipToView;
uniform bool ortho;
uniform float cameraNear;
uniform bool useFog;
uniform bool cathedral;
uniform float focus;
uniform float lensBlur;
uniform float blurLimit;

float axialDepth(float d) {
    return -(clipToView[2].z * (2. * d - 1.) + clipToView[3].z)
          / (clipToView[2].w * (2. * d - 1.) + clipToView[3].w);
}

vec3 defocus(vec3 sharp, float z) {
    if (ortho || lensBlur <= 0.) return sharp;
    float coc = lensBlur * (z - focus) / max(.001, z);
    // Protect a foreground face by dropping samples from a different focal plane.
    float radius = min(abs(coc), coc >= 0. ? blurLimit : blurLimit * .24);
    if (radius < .45) return sharp;
    vec3 accum = sharp;
    float weights = 1.;
    vec2 delta = vec2(1., 0.);
    const mat2 turn = mat2(-.73736888, .67549029, -.67549029, -.73736888);
    for (int i = 0; i < DOF_TAPS; i++) {
        float r = sqrt((float(i) + .5) / float(DOF_TAPS));
        vec2 tap = screenUV + pixel * delta * radius * r;
        float depth = axialDepth(textureLod(zBuffer, tap, 0.).r);
        float separation = abs(depth - z) / max(.15, min(depth, z));
        float weight = 1. - smoothstep(.028, .23, separation);
        accum += weight * textureLod(beauty, tap, 0.).rgb;
        weights += weight;
        delta = turn * delta;
    }
    return mix(sharp, accum / weights, smoothstep(.45, 1.12, radius));
}

vec3 filteredColor() {
    vec3 center = texture2D(beauty, screenUV).rgb;
    #ifdef ANTIALIAS
        vec3 weights = vec3(.2126, .7152, .0722);
        vec3 u = texture2D(beauty, screenUV + vec2(0., pixel.y)).rgb;
        vec3 d = texture2D(beauty, screenUV - vec2(0., pixel.y)).rgb;
        vec3 r = texture2D(beauty, screenUV + vec2(pixel.x, 0.)).rgb;
        vec3 l = texture2D(beauty, screenUV - vec2(pixel.x, 0.)).rgb;
        vec2 gradient = vec2(dot(u - d, weights), dot(l - r, weights));
        float slope = length(gradient);
        if (slope > .055 + dot(center, weights) * .135) {
            vec2 tangent = pixel * gradient / max(.0001, slope);
            vec3 edge = .5 * (texture2D(beauty, screenUV + tangent * .67).rgb
                            + texture2D(beauty, screenUV - tangent * .67).rgb);
            return mix(center, edge, .58);
        }
    #endif
    return center;
}

vec3 upsampleFog(float distanceToSurface) {
    vec2 grid = screenUV / fogPixel - .5;
    vec2 origin = (floor(grid) + .5) * fogPixel;
    vec2 fraction = fract(grid);
    vec3 total = vec3(0.);
    float importance = 0.;
    for (int i = 0; i < 4; i++) {
        vec2 corner = vec2(mod(float(i), 2.), floor(float(i) * .5));
        vec4 cell = texture2D(atmosphere, origin + corner * fogPixel);
        vec2 weight = mix(1. - fraction, fraction, corner);
        float separation = abs(cell.a - min(1., distanceToSurface / 54.));
        float influence = weight.x * weight.y / (1. + 6500. * separation * separation);
        total += cell.rgb * influence;
        importance += influence;
    }
    return total / max(.00001, importance);
}

void main() {
    float depth = texture2D(zBuffer, screenUV).r;
    float viewZ = axialDepth(depth);
    vec3 color = defocus(filteredColor(), viewZ);
    if (cathedral) {
        float value = dot(color, vec3(.24, .64, .12));
        float cold = 1. - smoothstep(.025, .31, value);
        color *= mix(vec3(1.025, 1., .978), vec3(.745, .916, 1.132), cold);
    }
    if (useFog) {
        vec4 p = clipToView * vec4(screenUV * 2. - 1., depth * 2. - 1., 1.);
        float distanceToSurface = ortho ? -p.z / p.w - cameraNear : length(p.xyz / p.w);
        float attenuation = exp(-fogDensity * .88 * clamp(distanceToSurface - .36, 0., 53.));
        if (depth > .999999) attenuation = mix(1., attenuation, .5);
        color = color * attenuation + upsampleFog(distanceToSurface);
    }
    if (glow > 0.) {
        vec3 bloom = textureLod(highlights, screenUV, 1.1).rgb * .32
                   + textureLod(highlights, screenUV, 2.55).rgb * .39
                   + textureLod(highlights, screenUV, 3.9).rgb * .29;
        color += glow * bloom;
    }
    vec2 q = (screenUV - .5) * 2.;
    color *= 1. - .32 * smoothstep(.25, 1.92, dot(q, q));
    gl_FragColor = vec4(color, 1.);
    #include <tonemapping_fragment>
    #include <colorspace_fragment>
    #include <dithering_fragment>
}
`
