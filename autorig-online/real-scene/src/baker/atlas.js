// A draw is laid out in world units. Adjacent faces share an island only while
// the same signed axis is their best orthographic projection.
function orientation(p, t) {
  const a = t * 9;
  const bx = p[a + 3] - p[a], by = p[a + 4] - p[a + 1], bz = p[a + 5] - p[a + 2];
  const cx = p[a + 6] - p[a], cy = p[a + 7] - p[a + 1], cz = p[a + 8] - p[a + 2];
  const x = by * cz - bz * cy;
  const y = bz * cx - bx * cz;
  const z = bx * cy - by * cx;
  if (Math.abs(x) >= Math.abs(y) && Math.abs(x) >= Math.abs(z)) return x >= 0 ? 0 : 1;
  if (Math.abs(y) >= Math.abs(z)) return y >= 0 ? 2 : 3;
  return z >= 0 ? 4 : 5;
}

function islands(draw) {
  const { points, ids } = draw;
  const count = points.length / 9;
  const parent = new Int32Array(count);
  const axis = new Uint8Array(count);
  const corners = new Map();
  function root(i) {
    while (parent[i] !== i) {
      parent[i] = parent[parent[i]];
      i = parent[i];
    }
    return i;
  }
  for (let t = 0; t < count; t++) {
    parent[t] = t;
    axis[t] = orientation(points, t);
    for (let k = t * 3; k < t * 3 + 3; k++) {
      const key = ids[k] * 6 + axis[t];
      const other = corners.get(key);
      if (other === undefined) corners.set(key, t);
      else parent[root(t)] = root(other);
    }
  }
  const charts = new Map();
  const xy = new Float32Array(count * 6);
  for (let t = 0; t < count; t++) {
    const owner = root(t);
    let chart = charts.get(owner);
    if (!chart) {
      chart = { minX: Infinity, minY: Infinity, maxX: -Infinity, maxY: -Infinity, faces: [], xy, draw };
      charts.set(owner, chart);
    }
    const normalAxis = axis[t] >> 1;
    const u = (normalAxis + 1) % 3;
    const v = (normalAxis + 2) % 3;
    chart.faces.push(t);
    for (let k = t * 3; k < t * 3 + 3; k++) {
      const x = points[k * 3 + u], y = points[k * 3 + v];
      xy[k * 2] = x;
      xy[k * 2 + 1] = y;
      chart.minX = Math.min(chart.minX, x);
      chart.minY = Math.min(chart.minY, y);
      chart.maxX = Math.max(chart.maxX, x);
      chart.maxY = Math.max(chart.maxY, y);
    }
  }
  return [...charts.values()];
}

function pack(charts, side, gutter, density) {
  let x = 0, y = 0, shelf = 0;
  for (const c of charts) {
    c.w = Math.max(2, Math.ceil(c.width * density) + 1);
    c.h = Math.max(2, Math.ceil(c.height * density) + 1);
    const w = c.w + 2 * gutter, h = c.h + 2 * gutter;
    if (w > side || h > side) return false;
    if (x + w > side) {
      y += shelf;
      x = 0;
      shelf = 0;
    }
    if (y + h > side) return false;
    c.x = x + gutter;
    c.y = y + gutter;
    shelf = Math.max(shelf, h);
    x += w;
  }
  return true;
}

export function buildAtlas(draws, requested) {
  let charts = [];
  const shared = new Map();
  for (const draw of draws) {
    draw.uv = new Uint16Array(draw.points.length / 3 * 2);
    if (draw.sourceUV) {
      // Unity's authored UV2 islands already have a scale/offset and gutters.
      const key = draw.page;
      if (!shared.has(key)) shared.set(key, { imported: [], minX: 0, minY: 0, maxX: 1, maxY: 1 });
      const chart = shared.get(key);
      chart.imported.push(draw);
      chart.maxX = chart.maxY = Math.max(chart.maxX, Math.sqrt(draw.surfaceArea));
    } else {
      charts = charts.concat(islands(draw));
    }
  }
  for (const chart of shared.values()) {
    chart.maxX = chart.maxY = Math.sqrt(chart.imported.reduce((a, d) => a + d.surfaceArea, 0));
    charts.push(chart);
  }
  let area = 0;
  for (const c of charts) {
    c.width = Math.max(c.maxX - c.minX, 1e-7);
    c.height = Math.max(c.maxY - c.minY, 1e-7);
    area += c.width * c.height;
  }
  charts.sort((a, b) => b.height - a.height || b.width - a.width);
  let side = requested;
  // Keep a full border for bilinear sampling. Increase resolution when the
  // selected scene would otherwise force two unrelated islands to share UVs.
  const gutter = 2;
  while (!pack(charts, side, gutter, 0)) {
    side *= 2;
    if (side > 2048) throw new Error('Too many lightmap charts. Split the static selection or provide UV2.');
  }
  let lo = 0, hi = side / Math.sqrt(area);
  for (let i = 0; i < 21; i++) {
    const density = (hi + lo) / 2;
    if (pack(charts, side, gutter, density)) lo = density;
    else hi = density;
  }
  pack(charts, side, gutter, lo);
  const coord = value => Math.round((value + 0.5) * 65535 / side);
  for (const c of charts) {
    if (c.imported) {
      for (const { sourceUV, uv } of c.imported) {
        for (let i = 0; i < uv.length; i += 2) {
          uv[i] = coord(c.x + sourceUV[i] * (c.w - 1));
          uv[i + 1] = coord(c.y + sourceUV[i + 1] * (c.h - 1));
        }
      }
      continue;
    }
    for (const t of c.faces) {
      for (let i = 6 * t; i < 6 * t + 6; i += 2) {
        c.draw.uv[i] = coord(c.x + (c.xy[i] - c.minX) / c.width * (c.w - 1));
        c.draw.uv[i + 1] = coord(c.y + (c.xy[i + 1] - c.minY) / c.height * (c.h - 1));
      }
    }
  }
  return { side, chartCount: charts.length, gutter, texelsPerMetre: lo };
}
