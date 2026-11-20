// AutoRig car engine: a JavaScript port of the Real Cars vehicle physics core (com.realcars.core, branch
// ai-cars-engine): the tyre law, the wheel integration, the suspension, the differential and the Ackermann steering are
// VehiclePhysicsMath line for line; the chassis host is the sphere-sweep contact path of VehiclePhysicsController
// (rigid tyre, no unsprung DOF) on a rigid body of its own; the drivetrain is a reduced DrivetrainModel (crank, friction
// clutch, automatic gearbox, final drive) co-stepped with the wheels at 1 ms as the connected backend does.
// No dependencies. SI units. Frame: right-handed, +Y up, +Z forward, +X LEFT (the AutoRig canonical frame), so the
// car's right is -X; a positive steer turns right, as in Real Cars.
// Setup data keeps the field names of realcars.vehicle-setup.v1 (Physics.MassKg ...), so a Real Cars setup JSON loads.

export const VERSION = 'autorig-car-engine 0.1.0 (Real Cars core port)';
const G = 9.81;

// ---------------------------------------------------------------------------------------------- small vector kit
const v3 = (x = 0, y = 0, z = 0) => [x, y, z];
const add = (a, b) => [a[0] + b[0], a[1] + b[1], a[2] + b[2]];
const sub = (a, b) => [a[0] - b[0], a[1] - b[1], a[2] - b[2]];
const mul = (a, s) => [a[0] * s, a[1] * s, a[2] * s];
const dot = (a, b) => a[0] * b[0] + a[1] * b[1] + a[2] * b[2];
const cross = (a, b) => [a[1] * b[2] - a[2] * b[1], a[2] * b[0] - a[0] * b[2], a[0] * b[1] - a[1] * b[0]];
const len = (a) => Math.hypot(a[0], a[1], a[2]);
const norm = (a) => { const l = len(a); return l > 1e-12 ? mul(a, 1 / l) : [0, 0, 0]; };
const qrot = (q, v) => {                                 // q = [x, y, z, w]
  const u = [q[0], q[1], q[2]], t = mul(cross(u, v), 2);
  return add(add(v, mul(t, q[3])), cross(u, t));
};
const qinv = (q) => [-q[0], -q[1], -q[2], q[3]];
const qmul = (a, b) => [
  a[3] * b[0] + a[0] * b[3] + a[1] * b[2] - a[2] * b[1],
  a[3] * b[1] - a[0] * b[2] + a[1] * b[3] + a[2] * b[0],
  a[3] * b[2] + a[0] * b[1] - a[1] * b[0] + a[2] * b[3],
  a[3] * b[3] - a[0] * b[0] - a[1] * b[1] - a[2] * b[2]];
const qnorm = (q) => { const l = Math.hypot(q[0], q[1], q[2], q[3]) || 1; return [q[0] / l, q[1] / l, q[2] / l, q[3] / l]; };
const clamp = (v, lo, hi) => Math.max(lo, Math.min(hi, v));
const clamp01 = (v) => clamp(v, 0, 1);
const lerp = (a, b, t) => a + (b - a) * t;

// ---------------------------------------------------------------------------------------------- VehiclePhysicsMath
export function surface(over = {}) {
  return { Key: 'asphalt.dry', PeakFriction: 1.0, ReferenceLoadN: 3500, LoadExponent: 0.90, PeakSlipRatio: 0.10,
    PeakSlipAngleRad: 7 * Math.PI / 180, SlidingFraction: 0.75, SlidingSpeedFrictionLoss: 0.25, SlidingSpeedHalfLossMps: 20,
    LateralFrictionRatio: 1, FalloffRate: 1, CombinedSlipExponent: 2, RollingResistanceFactor: 1, ...over };
}
export const SURFACES = {
  dry: () => surface(), wet: () => surface({ Key: 'asphalt.wet', PeakFriction: 0.65 }),
  gravel: () => surface({ Key: 'gravel', PeakFriction: 0.50 }),
  snow: () => surface({ Key: 'snow', PeakFriction: 0.32, PeakSlipRatio: 0.16, PeakSlipAngleRad: 9 * Math.PI / 180,
    SlidingFraction: 0.85, FalloffRate: 0.6, RollingResistanceFactor: 2.5 }),
  ice: () => surface({ Key: 'ice', PeakFriction: 0.12, PeakSlipRatio: 0.06, PeakSlipAngleRad: 4 * Math.PI / 180,
    SlidingFraction: 0.70, FalloffRate: 1.3 }),
};
export function suspension(over = {}) {
  return { SpringRateNPerM: 34000, CompressionDampingNsPerM: 2200, ReboundDampingNsPerM: 3400, DroopM: 0.080, BumpM: 0.140,
    StopZoneM: 0.025, StopRateNPerM: 200000, StopDampingNsPerM: 2000, AntiPitchDriveFraction: 0.30,
    AntiPitchBrakeFraction: 0.20, DamperKneeMps: 0, CompressionFastDampingNsPerM: 0, ReboundFastDampingNsPerM: 0,
    RideHeightOffsetM: 0, ToeDeg: 0, ...over };
}

export function peakForce(loadN, s) {
  if (loadN <= 0) return 0;
  return Math.max(0, s.PeakFriction) * s.ReferenceLoadN * Math.pow(loadN / Math.max(1, s.ReferenceLoadN), s.LoadExponent);
}
export const normalizedSideSlip = (alpha, s) => Math.tan(clamp(alpha, -1.5, 1.5)) / Math.tan(Math.max(0.001, s.PeakSlipAngleRad));
export function combinedSlip(sx, sy, s) {
  const n = s.CombinedSlipExponent;
  if (n === 2 || !(n >= 1)) return Math.sqrt(sx * sx + sy * sy);
  const ax = Math.abs(sx), ay = Math.abs(sy), top = Math.max(ax, ay);
  if (top < 1e-300) return 0;
  return top * Math.pow(Math.pow(ax / top, n) + Math.pow(ay / top, n), 1 / n);
}
// -> [longitudinal N, lateral N, utilisation]
export function evaluateTirePrepared(peak, sy, kappa, s, slipSpeed) {
  const sx = kappa / Math.max(0.001, s.PeakSlipRatio);
  const slip = combinedSlip(sx, sy, s);
  if (slip < 1e-12) return [0, 0, 0];
  let sliding = clamp(s.SlidingFraction, 0, 1);
  if (slip > 1 && slipSpeed > 0 && s.SlidingSpeedFrictionLoss > 0)
    sliding *= 1 - clamp(s.SlidingSpeedFrictionLoss, 0, 1) * slipSpeed / (slipSpeed + Math.max(0.1, s.SlidingSpeedHalfLossMps));
  let curve;
  if (slip <= 1) curve = 2 * slip / (1 + slip * slip);
  else {
    let tail = slip - 1;
    const falloff = s.FalloffRate;
    if (falloff !== 1 && falloff > 0) tail *= falloff;
    curve = sliding + (1 - sliding) * Math.exp(-tail);
  }
  let lateral = peak * curve * sy / slip;
  const ratio = s.LateralFrictionRatio;
  if (ratio !== 1 && ratio > 0) lateral *= ratio;
  return [peak * curve * sx / slip, lateral, curve];
}
export function evaluateTire(loadN, kappa, alpha, s, slipSpeed = 0) {
  const peak = peakForce(loadN, s);
  if (peak <= 0) return [0, 0, 0];
  return evaluateTirePrepared(peak, normalizedSideSlip(alpha, s), kappa, s, slipSpeed);
}
export function splitDifferential(sumNm, wl, wr, d) {
  let difference = 0;
  if (!d.Open) {
    const bias = Math.max(1, sumNm * (wl + wr) * 0.5 >= 0 ? d.DriveBias : d.CoastBias);
    const cap = Math.max(0, d.PreloadHalfDifferenceNm) + 0.5 * Math.abs(sumNm) * (bias - 1) / (bias + 1);
    difference = -cap * Math.tanh((wl - wr) / Math.max(0.001, d.SmoothingRadPerSec));
  }
  return [0.5 * sumNm + difference, 0.5 * sumNm - difference];
}
export function splitDifferentialStep(sumNm, wl, wr, d, inertia, dt) {
  const w = splitDifferential(sumNm, wl, wr, d);
  const bound = inertia * Math.abs(wl - wr) / (2 * dt);
  const coupling = clamp(0.5 * (w[0] - w[1]), -bound, bound);
  return [0.5 * sumNm + coupling, 0.5 * sumNm - coupling];
}
export function damperForce(speed, s) {
  const slow = speed >= 0 ? s.CompressionDampingNsPerM : s.ReboundDampingNsPerM;
  const knee = s.DamperKneeMps;
  if (!(knee > 0)) return slow * speed;
  const a = Math.abs(speed);
  if (a <= knee) return slow * speed;
  const fast = speed >= 0 ? s.CompressionFastDampingNsPerM : s.ReboundFastDampingNsPerM;
  return Math.sign(speed) * (slow * knee + Math.max(0, fast) * (a - knee));
}
// -> {spring, damper, bump, droop, total}
export function evaluateSuspension(c, cv, staticLoad, s) {
  const bumpPen = Math.max(0, c - s.BumpM + s.StopZoneM);
  const droopPen = Math.max(0, -c - s.DroopM + s.StopZoneM);
  const spring = Math.max(0, staticLoad + s.SpringRateNPerM * c);
  const damper = damperForce(cv, s);
  const bump = bumpPen > 0 ? s.StopRateNPerM * bumpPen + s.StopDampingNsPerM * Math.max(0, cv) : 0;
  const droop = droopPen > 0 ? -s.StopRateNPerM * droopPen + s.StopDampingNsPerM * Math.min(0, cv) : 0;
  return { spring, damper, bump, droop, total: spring + damper + bump + droop };
}
// +input turns right; -> [left wheel rad, right wheel rad]
export function ackermann(input, maxInnerRad, wheelbase, track) {
  const inner = Math.abs(clamp(input, -1, 1)) * maxInnerRad;
  if (inner < 1e-7) return [0, 0];
  const outer = Math.atan(wheelbase / (wheelbase / Math.tan(inner) + track));
  return input > 0 ? [outer, inner] : [-inner, -outer];
}
const RELAX_MIN_SPEED = 1.0, RELAX_FULL_SPEED = 10.0;
function lagged(relaxed, carried, lag, limit, slip) {
  if (!relaxed) return slip;
  if (Math.abs(slip) >= limit) return slip;
  return clamp((clamp(carried, -limit, limit) + lag * slip) / (1 + lag), -limit, limit);
}
// Implicit wheel angular momentum over dt in <= 1 ms substeps (AdvanceWheel). state.transient carries the lagged slip.
// -> {omega, fx, fy, slipRatio, slipAngle}
export function advanceWheel(dt, omega, driveNm, brakeNm, inertia, radius, vLong, vLat, loadN, s, decay, relaxLen, state) {
  const steps = Math.max(1, Math.ceil(dt / 0.001 - 1e-9));
  const h = dt / steps;
  let fx = 0, fy = 0;
  const den = Math.max(1, Math.abs(vLong));
  const alpha = Math.atan2(-vLat, den);
  const effLen = relaxLen * Math.min(1, Math.abs(vLong) / RELAX_FULL_SPEED);
  const relaxed = effLen > 1e-4;
  const lag = relaxed ? h * Math.max(Math.abs(vLong), RELAX_MIN_SPEED) / effLen : 0;
  const limit = Math.max(0.001, s.PeakSlipRatio);
  const peak = loadN > 0 ? peakForce(loadN, s) : 0;
  const sy = peak > 0 ? normalizedSideSlip(alpha, s) : 0;
  const brake = Math.max(0, brakeNm);
  const slipSpeed = (w) => { if (!decay) return 0; const sx = w * radius - vLong; return Math.sqrt(sx * sx + vLat * vLat); };
  const tire = (k, w) => (peak > 0 ? evaluateTirePrepared(peak, sy, k, s, slipSpeed(w)) : [0, 0, 0]);
  if (!relaxed) state.transient = 0;
  for (let step = 0; step < steps; step++) {
    const old = omega, carried = state.transient;
    if (loadN <= 0) {
      state.transient = 0;
      const free = old + h * driveNm / inertia, bs = h * brake / inertia;
      omega = free >= 0 ? Math.max(0, free - bs) : Math.min(0, free + bs);
      continue;
    }
    const noBrakeAtZero = -inertia * old / h - driveNm + tire(lagged(relaxed, carried, lag, limit, -vLong / den), 0)[0] * radius;
    if (Math.abs(noBrakeAtZero) <= brake) omega = 0;
    else {
      const direction = noBrakeAtZero < 0 ? 1 : -1;
      const bound = Math.abs(old) + h / inertia * (Math.abs(driveNm) + brake + peak * radius) + 1;
      let low = direction > 0 ? 0 : -bound, high = direction > 0 ? bound : 0;
      for (let it = 0; it < 22; it++) {
        const mid = 0.5 * (low + high);
        const f = tire(lagged(relaxed, carried, lag, limit, (mid * radius - vLong) / den), mid);
        const residual = inertia * (mid - old) / h - driveNm + f[0] * radius + direction * brake;
        if (residual > 0) high = mid; else low = mid;
      }
      omega = 0.5 * (low + high);
    }
    const eff = lagged(relaxed, carried, lag, limit, (omega * radius - vLong) / den);
    if (relaxed) state.transient = eff;
    const f = tire(eff, omega);
    fx += f[0] / steps; fy += f[1] / steps;
  }
  return { omega, fx, fy, slipRatio: (omega * radius - vLong) / den, slipAngle: alpha };
}

// ---------------------------------------------------------------------------------------------- setup (vehicle-setup.v1)
export function defaultSetup(over = {}) {
  const s = {
    Schema: 'realcars.vehicle-setup.v1', VehicleId: 'default', DisplayName: 'Car', DrivenAxles: 'Rear',
    Physics: {
      MassKg: 1420, WheelbaseM: 2.62, FrontTrackM: 1.58, RearTrackM: 1.60, WheelRadiusM: 0.325, WheelInertiaKgM2: 2,
      FrontWeightFraction: 0.52, CenterOfMassM: { x: 0, y: 0.50, z: 0.0524 }, InertiaKgM2: { x: 1766.72, y: 2011.67, z: 360.92 },
      FrontSuspension: suspension(), RearSuspension: suspension({ SpringRateNPerM: 36000, CompressionDampingNsPerM: 2300, ReboundDampingNsPerM: 3500 }),
      FrontAntiRollNPerM: 7000, RearAntiRollNPerM: 5500, MaxInnerSteerDegrees: 34, SteerSlewPerSecond: 3,
      HighSpeedSteerFraction: 0.35, SteeringFadeSpeedMps: 45, FrontBrakeNm: 2800, RearBrakeNm: 1200, RearHandbrakeNm: 1600,
      AbsEnabled: true, TcsEnabled: true, EscEnabled: true, AbsTargetSlip: 0.16, TcsTargetSlip: 0.16, TcsCombinedSlip: true,
      EscYawGainNmPerRadS: 1400, AirDensityKgM3: 1.225, DragAreaM2: 0.68, RollingCoefficient: 0.014, DownforceAreaM2: 0.45,
      DownforceFrontFraction: 0.45, DefaultSurface: surface(),
      Differential: { Open: false, DriveBias: 2.5, CoastBias: 1.5, PreloadHalfDifferenceNm: 35, SmoothingRadPerSec: 0.5 },
      LateralImpulseBudgetWheels: 4, SlidingSpeedFrictionDecay: true, TireRelaxationLengthM: 0.30, WheelWidthM: 0.22,
    },
    Combustion: {
      EngineInertiaKgM2: 0.24, IdleRpm: 900, FuelCutRpm: 7000, ClutchCapacityNm: 450, ClutchRampSeconds: 0.20,
      ShiftSeconds: 0.25, FinalDrive: 3.90, Efficiency: 0.90, ReverseRatio: -3.20,
      ForwardRatios: [3.40, 2.18, 1.55, 1.18, 0.96, 0.80], FullThrottleTorqueCurve: null, AutoUpshiftRpm: 0, AutoDownshiftRpm: 0,
    },
    HullCentre: { x: 0, y: 0.72, z: 0 }, HullSize: { x: 1.78, y: 1.05, z: 4.30 },
  };
  return mergeSetup(s, over);
}
export function mergeSetup(base, over) {
  if (!over) return base;
  for (const k of Object.keys(over)) {
    const v = over[k];
    if (v && typeof v === 'object' && !Array.isArray(v) && base[k] && typeof base[k] === 'object') mergeSetup(base[k], v);
    else if (v !== undefined && v !== null) base[k] = v;
  }
  return base;
}
// A setup from the measured geometry of a rigged car (AutoRig vehicle rig): wheel centres in the canonical frame (m).
// wheels: {FL, FR, RL, RR: {x, y, z, r, w}}, body box: {min: [x, y, z], max: [...]}; mass from the box when not given.
export function setupFromGeometry(geo, over = {}) {
  const w = geo.wheels;
  const wb = Math.abs((w.FL.z + w.FR.z) / 2 - (w.RL.z + w.RR.z) / 2);
  const ft = Math.abs(w.FL.x - w.FR.x), rt = Math.abs(w.RL.x - w.RR.x);
  const r = (w.FL.r + w.FR.r + w.RL.r + w.RR.r) / 4;
  const b = geo.body;
  const L = b.max[2] - b.min[2], W = b.max[0] - b.min[0], H = b.max[1] - b.min[1];
  // body-volume mass: a hatchback (4.0 x 1.75 x 1.45 m) ~1250 kg, an SUV (4.8 x 1.95 x 1.8) ~2150 kg
  const mass = geo.massKg || clamp(125 * L * W * H + 0, 500, 6000);
  const k = mass / 1420;
  const hCom = clamp(0.28 * H + 0.1 * r, 0.3, 1.0);   // engine, gearbox and frame sit low in the shell
  const set = defaultSetup({
    DisplayName: geo.name || 'Car', DrivenAxles: geo.drivenAxles || 'Rear',
    Physics: {
      MassKg: mass, WheelbaseM: wb, FrontTrackM: ft, RearTrackM: rt, WheelRadiusM: r, WheelWidthM: (w.FL.w || 0.22),
      WheelInertiaKgM2: 2 * k * Math.pow(r / 0.325, 2),
      CenterOfMassM: { x: 0, y: hCom, z: (0.52 - 0.5) * wb },
      // a box of the body's size, 0.8 of its dimensions effective (the mass sits inside the shell)
      InertiaKgM2: { x: mass * ((0.8 * L) ** 2 + (0.8 * H) ** 2) / 12, y: mass * ((0.8 * L) ** 2 + (0.8 * W) ** 2) / 12, z: mass * ((0.8 * W) ** 2 + (0.8 * H) ** 2) / 12 },
      FrontSuspension: suspension({ SpringRateNPerM: 34000 * k, CompressionDampingNsPerM: 2200 * k, ReboundDampingNsPerM: 3400 * k, StopRateNPerM: 200000 * k, StopDampingNsPerM: 2000 * k, BumpM: clamp(0.43 * r, 0.08, 0.3), DroopM: clamp(0.25 * r, 0.05, 0.2) }),
      RearSuspension: suspension({ SpringRateNPerM: 36000 * k, CompressionDampingNsPerM: 2300 * k, ReboundDampingNsPerM: 3500 * k, StopRateNPerM: 200000 * k, StopDampingNsPerM: 2000 * k, BumpM: clamp(0.43 * r, 0.08, 0.3), DroopM: clamp(0.25 * r, 0.05, 0.2) }),
      FrontAntiRollNPerM: 7000 * k, RearAntiRollNPerM: 5500 * k,
      FrontBrakeNm: 2800 * k * r / 0.325, RearBrakeNm: 1200 * k * r / 0.325, RearHandbrakeNm: 1600 * k * r / 0.325,
      EscYawGainNmPerRadS: 1400 * k, DragAreaM2: 0.30 * W * H, DownforceAreaM2: 0.2 * W * H,
      DefaultSurface: surface({ ReferenceLoadN: 3500 * k }),
    },
    Combustion: { ClutchCapacityNm: 450 * k, FinalDrive: 3.90 * r / 0.325, TorqueScale: k },
    HullCentre: { x: (b.min[0] + b.max[0]) / 2, y: (b.min[1] + b.max[1]) / 2 + 0.12 * H, z: (b.min[2] + b.max[2]) / 2 - (w.FL.z + w.RL.z) / 2 },
    HullSize: { x: W, y: 0.76 * H, z: L },
  });
  return mergeSetup(set, over);
}

// ---------------------------------------------------------------------------------------------- drivetrain (reduced)
const CURVE_RPM = [900, 1600, 2800, 4200, 5400, 6500, 7000], CURVE_NM = [140, 200, 270, 320, 320, 280, 240];
const RPM = Math.PI / 30;
class Drivetrain {
  constructor(c) { this.c = c; this.reset(); }
  reset() { this.omega = this.c.IdleRpm * RPM; this.gear = 1; this.engagement = 0; this.shift = 0; this.cooldown = 0; this.fuelCut = false; this.axleNm = 0; }
  fullTorque(rpm) {
    const pts = this.c.FullThrottleTorqueCurve;
    const xs = pts ? pts.map((p) => p.Rpm) : CURVE_RPM, ys = pts ? pts.map((p) => p.Nm) : CURVE_NM;
    const k = this.c.TorqueScale || 1;
    if (rpm <= xs[0]) return ys[0] * k;
    for (let i = 1; i < xs.length; i++) if (rpm <= xs[i]) return lerp(ys[i - 1], ys[i], (rpm - xs[i - 1]) / (xs[i] - xs[i - 1])) * k;
    return ys[ys.length - 1] * k;
  }
  ratio() { const c = this.c; return this.gear === 0 ? 0 : (this.gear < 0 ? c.ReverseRatio : c.ForwardRatios[this.gear - 1]) * c.FinalDrive; }
  // one 1 ms substep; axleOmega = mean driven wheel speed; -> axle torque (wheel side sum), N*m
  step(h, throttle, axleOmega, wantReverse, braking) {
    const c = this.c, up = c.AutoUpshiftRpm || 6600, down = c.AutoDownshiftRpm || 2000;
    const rpm = this.omega / RPM;
    this.cooldown = Math.max(0, this.cooldown - h);
    // gear choice
    if (this.shift > 0) { this.shift -= h; if (this.shift <= 0) { this.gear = this.target; this.cooldown = 0.45; } }
    else {
      const standing = Math.abs(axleOmega) < 2;
      if (wantReverse && this.gear > 0 && standing) { this.target = -1; this.shift = c.ShiftSeconds; }
      else if (!wantReverse && this.gear < 0 && standing) { this.target = 1; this.shift = c.ShiftSeconds; }
      else if (this.gear > 0 && this.cooldown <= 0) {
        const n = c.ForwardRatios.length;
        const wheelRpm = (g) => Math.abs(axleOmega) * c.ForwardRatios[g - 1] * c.FinalDrive / RPM;
        if (this.gear < n && wheelRpm(this.gear) > lerp(2800, up, clamp01(throttle * 1.2))) { this.target = this.gear + 1; this.shift = c.ShiftSeconds; }
        else if (this.gear > 1 && wheelRpm(this.gear) < (throttle > 0.9 ? Math.min(up - 900, 3600) : down) && wheelRpm(this.gear - 1) < up - 400) { this.target = this.gear - 1; this.shift = c.ShiftSeconds; }
      }
    }
    const shifting = this.shift > 0;
    const ratio = this.ratio();
    const inputOmega = axleOmega * ratio;                 // gearbox input (clutch disc) speed
    // automatic clutch: opens for a shift and when the disc would drag the engine under idle with no throttle
    const idle = c.IdleRpm * RPM;
    const wantClosed = !shifting && ratio !== 0 && (throttle > 0.02 || inputOmega > idle * 1.15);
    const ramp = h / Math.max(0.02, shifting ? 0.05 : (Math.abs(axleOmega) > 4 ? 0.09 : c.ClutchRampSeconds));
    this.engagement = clamp(this.engagement + (wantClosed ? ramp : -ramp * 3), 0, 1);
    // fuel cut with hysteresis
    if (rpm > c.FuelCutRpm) this.fuelCut = true; else if (rpm < c.FuelCutRpm - 180) this.fuelCut = false;
    const th = this.fuelCut ? 0 : clamp01(throttle);
    // engine: full-load curve x throttle, pumping / friction drag, idle governor
    const drag = (18 + 0.012 * rpm) * (c.TorqueScale || 1);
    let engineNm = this.fullTorque(rpm) * th - drag * (1 - th);
    if (rpm < c.IdleRpm && !this.fuelCut) engineNm += clamp((c.IdleRpm - rpm) * 0.6, 0, 120) * (c.TorqueScale || 1);
    // friction clutch: capacity x engagement^2, smooth around lock
    const cap = c.ClutchCapacityNm * this.engagement * this.engagement;
    const clutchNm = cap * Math.tanh((this.omega - inputOmega) / 3.0);
    this.omega = Math.max(c.IdleRpm * 0.5 * RPM, this.omega + h * (engineNm - clutchNm) / c.EngineInertiaKgM2);
    this.axleNm = clutchNm * ratio * c.Efficiency;
    this.shifting = shifting;
    return this.axleNm;
  }
  get rpm() { return this.omega / RPM; }
}

// ---------------------------------------------------------------------------------------------- the vehicle
// ground(x, z) -> {y, n: [nx, ny, nz], surface?} : the road under a point (a plane when not given).
export class Vehicle {
  constructor(setup, opts = {}) {
    this.setup = setup; this.P = setup.Physics;
    this.ground = opts.ground || (() => ({ y: 0, n: [0, 1, 0] }));
    this.tick = opts.tick || 0.01;
    this.dt = new Drivetrain(setup.Combustion);
    this.cmd = { throttle: 0, brake: 0, steer: 0, handbrake: 0, reverse: false };
    this.wheels = [0, 1, 2, 3].map(() => ({ omega: 0, grounded: false, compression: 0, load: 0, fx: 0, fy: 0, slipRatio: 0,
      slipAngle: 0, steer: 0, transient: 0, spin: 0, contact: [0, 0, 0], n: [0, 1, 0], drive: 0, brake: 0, prevFx: 0, wasDriving: false }));
    this.reset(opts.position || [0, 0, 0], opts.yaw || 0);
  }
  // root pose: the point on the ground midway between the axles, +Z forward
  reset(rootPos = [0, 0, 0], yaw = 0) {
    this.q = [0, Math.sin(yaw / 2), 0, Math.cos(yaw / 2)];
    const c = this.P.CenterOfMassM;
    this.com = [c.x || 0, c.y, c.z || 0];
    this.x = add(rootPos, qrot(this.q, this.com));
    this.v = [0, 0, 0]; this.w = [0, 0, 0];
    this.filteredSteer = 0; this.time = 0;
    for (const w of this.wheels) Object.assign(w, { omega: 0, transient: 0, prevFx: 0, grounded: false, compression: 0, spin: 0 });
    this.dt.reset();
    this.tele = { speed: 0, rpm: this.dt.rpm, gear: 1, abs: 0, tcs: 0, esc: 0, upDot: 1, bodyContacts: 0 };
  }
  get rootPosition() { return sub(this.x, qrot(this.q, this.com)); }
  toWorld(local) { return add(this.x, qrot(this.q, sub(local, this.com))); }
  pointVelocity(p) { return add(this.v, cross(this.w, sub(p, this.x))); }
  mount(i) {
    const P = this.P, front = i < 2, s = front ? P.FrontSuspension : P.RearSuspension;
    return [(i % 2 === 0 ? 0.5 : -0.5) * (front ? P.FrontTrackM : P.RearTrackM), P.WheelRadiusM + s.BumpM - s.RideHeightOffsetM, (front ? 0.5 : -0.5) * P.WheelbaseM];
  }
  set(cmd) { Object.assign(this.cmd, cmd); }

  step(dtFrame) {                                          // fixed ticks inside
    this._acc = (this._acc || 0) + Math.min(dtFrame, 0.1);
    let n = 0;
    while (this._acc >= this.tick && n < 12) { this._tick(this.tick); this._acc -= this.tick; n++; }
    return n;
  }

  _tick(dt) {
    const P = this.P, m = P.MassKg, R = P.WheelRadiusM, cmd = this.cmd;
    const up = qrot(this.q, [0, 1, 0]), fwd = qrot(this.q, [0, 0, 1]), right = qrot(this.q, [-1, 0, 0]);
    let F = [0, -m * G, 0], T = [0, 0, 0];
    const force = (f, p) => { F = add(F, f); T = add(T, cross(sub(p, this.x), f)); };
    const speed = dot(this.v, fwd);
    // --- steering (slew, high-speed fade, Ackermann, toe)
    const fade = lerp(1, P.HighSpeedSteerFraction, clamp01(Math.abs(speed) / Math.max(1, P.SteeringFadeSpeedMps)));
    const target = clamp(cmd.steer, -1, 1) * fade;
    const slew = P.SteerSlewPerSecond * dt;
    this.filteredSteer += clamp(target - this.filteredSteer, -slew, slew);
    const ak = ackermann(this.filteredSteer, P.MaxInnerSteerDegrees * Math.PI / 180, P.WheelbaseM, P.FrontTrackM);
    this.wheels[0].steer = ak[0] + P.FrontSuspension.ToeDeg * Math.PI / 180;
    this.wheels[1].steer = ak[1] - P.FrontSuspension.ToeDeg * Math.PI / 180;
    this.wheels[2].steer = P.RearSuspension.ToeDeg * Math.PI / 180; this.wheels[3].steer = -P.RearSuspension.ToeDeg * Math.PI / 180;
    // --- contact + suspension (ReadSweepContact)
    for (let i = 0; i < 4; i++) {
      const w = this.wheels[i], s = i < 2 ? P.FrontSuspension : P.RearSuspension;
      const top = this.toWorld(this.mount(i));
      // distance down the suspension line to the road (two refinements on a height field)
      let g = this.ground(top[0], top[2]), d = 0;
      for (let k = 0; k < 3; k++) {
        const al = dot(up, g.n);
        if (al < 0.05) { d = Infinity; break; }
        d = dot(sub(top, [top[0], g.y, top[2]]), g.n) / al + (k ? 0 : 0);
        const hit = sub(top, mul(up, d));
        const g2 = this.ground(hit[0], hit[2]);
        d += dot(sub(hit, [hit[0], g2.y, hit[2]]), g2.n) / Math.max(0.05, dot(up, g2.n));
        g = g2;
      }
      const alignment = dot(up, g.n);
      const required = R + s.BumpM - d;                    // wheel-centre compression the road asks for
      w.grounded = alignment >= 0.35 && required > -s.DroopM && d < Infinity;
      w.surface = g.surface || P.DefaultSurface;
      if (!w.grounded) { w.compression = -s.DroopM; w.load = 0; w.fx = w.fy = 0; w.prevFx = 0; continue; }
      w.compression = clamp(required, -s.DroopM, s.BumpM);
      const centre = sub(top, mul(up, s.BumpM - w.compression));
      w.contact = sub(top, mul(up, d)); w.n = g.n;
      const cv = -dot(this.pointVelocity(centre), g.n) / alignment;
      const staticLoad = m * G * (i < 2 ? P.FrontWeightFraction : 1 - P.FrontWeightFraction) * 0.5;
      const f = evaluateSuspension(w.compression, cv, staticLoad, s);
      // side-view links (anti-squat / -dive), previous tick's Fx
      const fraction = w.wasDriving ? s.AntiPitchDriveFraction : s.AntiPitchBrakeFraction;
      const links = w.prevFx * fraction * this.com[1] / P.WheelbaseM * (i < 2 ? -1 : 1);
      // a tyre pressed past the bump stop: the rigid stop carries what is left (travel limit guard)
      const over = Math.min(0.15, Math.max(0, required - s.BumpM));
      const guard = over > 0 ? 6 * s.StopRateNPerM * over + 2 * s.StopDampingNsPerM * Math.max(0, cv) : 0;
      w.load = Math.max(0, (f.total + links + guard) / alignment);
      w.susp = f;
    }
    // --- anti-roll bars
    for (const [a, b, rate] of [[0, 1, P.FrontAntiRollNPerM], [2, 3, P.RearAntiRollNPerM]]) {
      const A = this.wheels[a], B = this.wheels[b];
      if (!A.grounded || !B.grounded) continue;
      const f = clamp(rate * (A.compression - B.compression), -A.load, B.load);
      A.load = Math.max(0, A.load + f); B.load = Math.max(0, B.load - f);
    }
    for (const w of this.wheels) if (w.grounded) force(mul(w.n, w.load), w.contact);
    // --- brakes, ABS, ESC
    const yawRight = -dot(this.w, up);
    const brakeIn = clamp01(cmd.brake), hand = clamp01(cmd.handbrake);
    let absMax = 0, escMax = 0;
    const brakeNm = [0, 0, 0, 0];
    for (let i = 0; i < 4; i++) {
      const w = this.wheels[i];
      let b = brakeIn * (i < 2 ? P.FrontBrakeNm : P.RearBrakeNm);
      if (P.AbsEnabled && w.grounded && Math.abs(speed) > 2 && b > 0) {
        const lock = -w.slipRatio * Math.sign(speed);
        const red = clamp01((lock - P.AbsTargetSlip) / Math.max(0.02, P.AbsTargetSlip));
        b *= 1 - red; absMax = Math.max(absMax, red);
      }
      if (i >= 2) b += hand * P.RearHandbrakeNm;
      if (P.EscEnabled && Math.abs(speed) >= 5 && !hand) {
        const targetYaw = speed * Math.tan(this.filteredSteer * P.MaxInnerSteerDegrees * Math.PI / 180) / P.WheelbaseM;
        const error = yawRight - targetYaw;
        if (Math.abs(error) >= 0.10) {
          const rightWheel = error * Math.sign(speed) < 0;
          const oversteer = Math.abs(yawRight) > Math.abs(targetYaw) || yawRight * targetYaw < 0;
          if ((i % 2 === 1) === rightWheel && (i < 2) === oversteer) {
            const cap = Math.min(Math.max(1200, 0.35 * P.FrontBrakeNm), i < 2 ? P.FrontBrakeNm : P.RearBrakeNm);
            const e = Math.min(cap, (Math.abs(error) - 0.10) * P.EscYawGainNmPerRadS);
            b += e; escMax = Math.max(escMax, e);
          }
        }
      }
      brakeNm[i] = b;
    }
    // --- patch velocities and frames (fixed over the tick)
    const patch = this.wheels.map((w) => {
      if (!w.grounded) return null;
      const c = Math.cos(w.steer), s = Math.sin(w.steer);
      let f = add(mul(fwd, c), mul(right, s));
      f = norm(sub(f, mul(w.n, dot(f, w.n))));
      const r = norm(cross(f, w.n));
      const pv = this.pointVelocity(w.contact);
      return { f, r, vLong: dot(pv, f), vLat: dot(pv, r) };
    });
    // --- connected substeps: drivetrain + differential + wheels at 1 ms
    const driven = this.setup.DrivenAxles === 'Front' ? [[0, 1]] : this.setup.DrivenAxles === 'All' ? [[0, 1], [2, 3]] : [[2, 3]];
    const sub_n = Math.max(1, Math.round(dt / 0.001)), h = dt / sub_n;
    const accFx = [0, 0, 0, 0], accFy = [0, 0, 0, 0];
    const dirn = Math.abs(speed) > 1 ? Math.sign(speed) : (this.dt.gear < 0 ? -1 : 1);
    let tcsMax = 0, axleSum = 0;
    for (let k = 0; k < sub_n; k++) {
      let wsum = 0; for (const ax of driven) wsum += 0.5 * (this.wheels[ax[0]].omega + this.wheels[ax[1]].omega);
      let axle = this.dt.step(h, cmd.throttle, wsum / driven.length, !!cmd.reverse, brakeIn > 0.05);
      // traction control: torque only, on the driven slip in the rolling direction
      if (P.TcsEnabled && axle * dirn > 0) {
        let slip = 0, alpha = 0;
        for (const ax of driven) for (const i of ax) if (this.wheels[i].grounded) { slip = Math.max(slip, this.wheels[i].slipRatio * dirn); alpha = Math.max(alpha, Math.abs(this.wheels[i].slipAngle)); }
        let tgt = P.TcsTargetSlip;
        if (P.TcsCombinedSlip) tgt = Math.max(0.02, tgt * clamp01(1 - alpha / Math.max(0.02, 0.8 * P.DefaultSurface.PeakSlipAngleRad)));
        const red = clamp01((slip - tgt) / Math.max(0.02, tgt));
        axle *= 1 - red; tcsMax = Math.max(tcsMax, red);
      }
      axleSum += axle / sub_n;
      const drive = [0, 0, 0, 0];
      for (const ax of driven) {
        const t = splitDifferentialStep(axle / driven.length, this.wheels[ax[0]].omega, this.wheels[ax[1]].omega, P.Differential, P.WheelInertiaKgM2, h);
        drive[ax[0]] = t[0]; drive[ax[1]] = t[1];
      }
      for (let i = 0; i < 4; i++) {
        const w = this.wheels[i], p = patch[i];
        const r = advanceWheel(h, w.omega, drive[i], brakeNm[i], P.WheelInertiaKgM2, R, p ? p.vLong : 0, p ? p.vLat : 0,
          p ? w.load : 0, w.surface || P.DefaultSurface, P.SlidingSpeedFrictionDecay, P.TireRelaxationLengthM, w);
        w.omega = r.omega; w.slipRatio = r.slipRatio; w.slipAngle = r.slipAngle; w.drive = drive[i];
        accFx[i] += r.fx / sub_n; accFy[i] += r.fy / sub_n;
      }
    }
    // --- tyre forces on the body
    for (let i = 0; i < 4; i++) {
      const w = this.wheels[i], p = patch[i];
      w.spin += w.omega * dt; w.brake = brakeNm[i];
      if (!p) continue;
      let fx = accFx[i], fy = accFy[i];
      // the four tyres together cannot reverse the patch's lateral velocity in one tick (low-speed stability)
      const budget = Math.abs(p.vLat) * m / (Math.max(1, P.LateralImpulseBudgetWheels) * dt);
      fy = clamp(fy, -budget, budget);
      // rolling resistance
      const rr = P.RollingCoefficient * (w.surface.RollingResistanceFactor || 1) * w.load;
      fx -= rr * Math.tanh(p.vLong / 0.5);
      w.fx = fx; w.fy = fy;
      w.wasDriving = w.drive * fx > 0 && Math.abs(w.drive) > brakeNm[i];
      w.prevFx = fx;
      force(add(mul(p.f, fx), mul(p.r, fy)), w.contact);
    }
    // --- aerodynamics
    const air = this.v, airSpeed = len(air);
    F = add(F, mul(air, -0.5 * P.AirDensityKgM3 * Math.max(0, P.DragAreaM2) * airSpeed));
    const down = 0.5 * P.AirDensityKgM3 * Math.max(0, P.DownforceAreaM2) * speed * speed;
    force(mul(up, -down * P.DownforceFrontFraction), this.toWorld([0, 0.5, P.WheelbaseM * 0.5]));
    force(mul(up, -down * (1 - P.DownforceFrontFraction)), this.toWorld([0, 0.5, -P.WheelbaseM * 0.5]));
    // --- body shell against the road (roll-over, belly, nose): hull box corners, mid edges and roof
    let contacts = 0;
    const hc = this.setup.HullCentre, hs = this.setup.HullSize;
    const kb = 60 * m, cb = 2 * Math.sqrt(kb * m / 4) * 0.35, mu = 0.55;
    for (const sx of [-0.5, 0, 0.5]) for (const sy of [-0.5, 0.5]) for (const sz of [-0.5, 0, 0.5]) {
      const lp = [hc.x + sx * hs.x * (sy > 0 ? 0.8 : 1), hc.y + sy * hs.y, hc.z + sz * hs.z * (sy > 0 ? 0.62 : 1)];
      const p = this.toWorld(lp), g = this.ground(p[0], p[2]);
      const pen = Math.min(0.25, dot(sub([p[0], g.y, p[2]], p), g.n));   // bounded: a step in the road never fires the car off
      if (pen <= 0) continue;
      contacts++;
      const pv = this.pointVelocity(p), vn = dot(pv, g.n);
      const fn = Math.min(40 * m * G / 4, Math.max(0, kb * pen - cb * vn));
      const vt = sub(pv, mul(g.n, vn)), vtl = len(vt);
      const ft = vtl > 1e-6 ? mul(vt, -mu * fn * Math.tanh(vtl / 0.3) / vtl) : [0, 0, 0];
      force(add(mul(g.n, fn), ft), p);
    }
    // --- integrate the body (semi-implicit Euler, body-frame inertia)
    const I = this.P.InertiaKgM2;
    this.v = add(this.v, mul(F, dt / m));
    const qi = qinv(this.q);
    const wl = qrot(qi, this.w), tl = qrot(qi, T);
    const Iw = [I.x * wl[0], I.y * wl[1], I.z * wl[2]];
    const gyro = cross(wl, Iw);
    const wl2 = [wl[0] + dt * (tl[0] - gyro[0]) / I.x, wl[1] + dt * (tl[1] - gyro[1]) / I.y, wl[2] + dt * (tl[2] - gyro[2]) / I.z];
    this.w = qrot(this.q, wl2);
    this.x = add(this.x, mul(this.v, dt));
    const dq = qmul([this.w[0] * dt * 0.5, this.w[1] * dt * 0.5, this.w[2] * dt * 0.5, 0], this.q);
    this.q = qnorm([this.q[0] + dq[0], this.q[1] + dq[1], this.q[2] + dq[2], this.q[3] + dq[3]]);
    this.time += dt;
    // bounded state: no solver step may leave the car with a non-number or an absurd spin
    const wl3 = len(this.w), vl3 = len(this.v);
    if (wl3 > 25) this.w = mul(this.w, 25 / wl3);
    if (vl3 > 130) this.v = mul(this.v, 130 / vl3);
    if (![...this.x, ...this.v, ...this.w, ...this.q].every(Number.isFinite)) {
      const g0 = this._good || { x: [0, 1, 0], q: [0, 0, 0, 1] };
      this.x = g0.x.slice(); this.q = g0.q.slice(); this.v = [0, 0, 0]; this.w = [0, 0, 0];
      for (const w of this.wheels) { w.omega = 0; w.transient = 0; w.prevFx = 0; }
      this.recovered = (this.recovered || 0) + 1;
    } else if ((this._goodAt || 0) + 0.5 < this.time) { this._good = { x: this.x.slice(), q: this.q.slice() }; this._goodAt = this.time; }
    this.tele = { speed, speedKmh: speed * 3.6, rpm: this.dt.rpm, gear: this.dt.gear, shifting: !!this.dt.shifting, abs: absMax, tcs: tcsMax,
      esc: escMax, upDot: up[1], bodyContacts: contacts, axleNm: axleSum, yawRate: yawRight,
      grounded: this.wheels.filter((w) => w.grounded).length };
  }

  // wheel pose for the renderer: centre (world), steer angle (rad, + = right), spin angle (rad), compression (m)
  wheelPose(i) {
    const w = this.wheels[i], s = i < 2 ? this.P.FrontSuspension : this.P.RearSuspension;
    const local = this.mount(i); local[1] -= s.BumpM - w.compression;
    return { centre: this.toWorld(local), local, steer: w.steer, spin: w.spin, compression: w.compression, grounded: w.grounded };
  }
}

// ---------------------------------------------------------------------------------------------- driver input helper
// Arcade keys -> commands: forward = throttle (brake when rolling backwards), back = brake, then reverse when stopped.
export function arcade(vehicle, keys) {
  const sp = vehicle.tele.speed || 0, rev = vehicle.cmd.reverse;
  let throttle = 0, brake = 0, reverse = rev;
  if (keys.forward) { if (rev && sp < -0.5) brake = 1; else { reverse = false; throttle = 1; } }
  if (keys.back) { if (!rev && sp > 0.5) brake = 1; else { reverse = true; throttle = keys.forward ? 0 : 1; } }
  if (!keys.forward && !keys.back && Math.abs(sp) < 0.3) brake = 0.3;   // hold on a slope
  vehicle.set({ throttle, brake, reverse, steer: (keys.right ? 1 : 0) - (keys.left ? 1 : 0), handbrake: keys.handbrake ? 1 : 0 });
}

// ---------------------------------------------------------------------------------------------- demo grounds
export function demoGround(x, z) {                          // a plane with a kicker ramp and a side bank (roll-over)
  // ramp: z 40..52, x -64..-56, rises 1.6 m (well beside the straight, so a launch run does not meet it)
  if (z > 40 && z < 52 && Math.abs(x + 60) < 4) { const t = (z - 40) / 12, s = 1.6 / 12; return { y: 1.6 * t, n: norm([0, 1, -s]) }; }
  // one-sided bank for the roll-over test: x 10..14 rises 1.5 m over 4 m, z -30..30
  if (Math.abs(z) < 30) {                                  // up 10..14, flat top 14..18, down 18..22
    const s = 1.5 / 4;
    if (x > 10 && x <= 14) return { y: (x - 10) * s, n: norm([-s, 1, 0]) };
    if (x > 14 && x <= 18) return { y: 1.5, n: [0, 1, 0] };
    if (x > 18 && x < 22) return { y: (22 - x) * s, n: norm([s, 1, 0]) };
  }
  return { y: 0, n: [0, 1, 0] };
}
