import { randomUUID } from 'node:crypto';
import { spawn } from 'node:child_process';
import { mkdir, open, readdir, rename, rm, stat, statfs } from 'node:fs/promises';
import path from 'node:path';
import * as zlib from 'node:zlib';

const PNG = Buffer.from('89504e470d0a1a0a', 'hex');
const PNG_END = Buffer.from('0000000049454e44ae426082', 'hex');
const idleTime = 15 * 60 * 1000;
const maxBytes = 8 * 1024 ** 3;
const maxStoredBytes = 16 * 1024 ** 3;
const serverJobs = 3;
const crcTable = Uint32Array.from({ length: 256 }, (_, index) => {
  let value = index;
  for (let bit = 0; bit < 8; bit++) value = (value >>> 1) ^ ((value & 1) ? 0xedb88320 : 0);
  return value;
});
function crc32(buffer) {
  if (zlib.crc32) return zlib.crc32(buffer);
  let crc = -1;
  for (const byte of buffer) crc = (crc >>> 8) ^ crcTable[(crc ^ byte) & 255];
  return (crc ^ -1) >>> 0;
}

function validFrame(png, job) {
  if (png.length < 45 || !png.subarray(0, 8).equals(PNG) || !png.subarray(-12).equals(PNG_END)) return false;
  if (png.readUInt32BE(8) !== 13 || png.toString('ascii', 12, 16) !== 'IHDR') return false;
  if (png.readUInt32BE(16) !== job.width || png.readUInt32BE(20) !== job.height) return false;
  let foundData = false;
  let offset = 8;
  while (offset + 12 <= png.length) {
    const end = offset + 12 + png.readUInt32BE(offset);
    if (end > png.length) return false;
    const type = png.toString('ascii', offset + 4, offset + 8);
    if (type === 'IHDR' && offset !== 8) return false;
    if (type === 'IDAT') foundData = true;
    if (type === 'IEND') return end === png.length && foundData;
    offset = end;
  }
  return false;
}

function problem(message, status = 400) {
  return Object.assign(new Error(message), { status });
}

function integer(value, min, max, name) {
  if (!Number.isInteger(value) || value < min || value > max) {
    throw problem(`${name} must be a whole number between ${min} and ${max}.`);
  }
  return value;
}

async function readBody(request, limit) {
  if (Buffer.isBuffer(request.body)) {
    if (request.body.length > limit) throw problem('Upload too large.', 413);
    return request.body;
  }
  if (Number(request.headers['content-length']) > limit) throw problem('Upload too large.', 413);
  const chunks = [];
  let total = 0;
  for await (const chunk of request) {
    total += chunk.length;
    if (total > limit) throw problem('Upload too large.', 413);
    chunks.push(chunk);
  }
  return Buffer.concat(chunks, total);
}

async function options(request) {
  let input = request.body;
  if (!input || Buffer.isBuffer(input)) {
    const bytes = await readBody(request, 4096);
    try {
      input = JSON.parse(bytes.toString('utf8'));
    } catch {
      throw problem('Invalid recording settings.');
    }
  }
  if (!input || !['mp4', 'png'].includes(input.format)) throw problem('Unknown recording format.');
  const start = integer(input.start, 0, 1000000, 'First frame');
  const end = integer(input.end, start, start + 8999, 'Last frame');
  const width = integer(input.width, 16, 4096, 'Width');
  const height = integer(input.height, 16, 4096, 'Height');
  if (width * height > 4096 * 2160) throw problem('Use DCI 4K resolution or lower.');
  if (input.format === 'mp4' && (width % 2 || height % 2)) throw problem('H.264 requires even dimensions.');
  const fps = integer(input.fps, 1, 240, 'Frame rate');
  const sceneName = String(input.sceneName || 'Scene').normalize('NFC')
    .replace(/[^\p{L}\p{N}._-]+/gu, '-').replace(/^[.-]+|[.-]+$/g, '').slice(0, 65) || 'Scene';
  return { start, end, width, height, fps, sceneName, format: input.format };
}

async function videoWriter(job) {
  const child = spawn('ffmpeg', [
    '-nostdin', '-hide_banner', '-loglevel', 'error', '-n', '-xerror',
    '-f', 'image2pipe', '-framerate', String(job.fps), '-c:v', 'png', '-threads', '2', '-i', 'pipe:0',
    '-an', '-vf', 'scale=in_range=full:out_range=tv:out_color_matrix=bt709,format=yuv420p',
    '-c:v', 'libx264', '-preset', 'veryfast', '-crf', '16', '-threads', '3',
    '-color_primaries', 'bt709', '-color_trc', 'bt709', '-colorspace', 'bt709',
    '-movflags', '+faststart', '-f', 'mp4', job.partial,
  ], { stdio: ['pipe', 'ignore', 'pipe'], windowsHide: true });
  let diagnostic = '';
  let pipeError;
  child.stderr.on('data', chunk => { diagnostic = (diagnostic + chunk.toString()).slice(-1400); });
  child.stdin.on('error', error => { pipeError = error; });
  const exited = new Promise(resolve => {
    child.once('close', code => resolve(code));
    child.once('error', error => { diagnostic = error.message; });
  });
  await new Promise((resolve, reject) => {
    child.once('spawn', resolve);
    child.once('error', () => reject(problem('FFmpeg could not start. Verify it is on the server PATH.', 503)));
  });
  function encodeError() {
    return problem(diagnostic.trim() || pipeError?.message || 'FFmpeg stopped unexpectedly.', 500);
  }
  return {
    async write(frame, png) {
      if (pipeError || !child.stdin.writable) throw encodeError();
      await new Promise((resolve, reject) => {
        child.stdin.write(png, error => error ? reject(encodeError()) : resolve());
      });
    },
    async finish() {
      child.stdin.end();
      if (await exited !== 0) throw encodeError();
    },
    async cancel() {
      if (child.exitCode === null) child.kill();
      await exited;
    },
  };
}

// PNG is already compressed. Stream stored entries into one archive and keep only
// directory records in memory. ZIP64 offsets allow a high-resolution sequence >4 GiB.
async function sequenceWriter(job) {
  const file = await open(job.partial, 'wx');
  const entries = [];
  let offset = 0;
  const date = new Date();
  const dosTime = (date.getHours() << 11) | (date.getMinutes() << 5) | (date.getSeconds() >> 1);
  const dosDate = ((date.getFullYear() - 1980) << 9) | ((date.getMonth() + 1) << 5) | date.getDate();
  async function append(bytes) {
    let written = 0;
    while (written < bytes.length) {
      const part = await file.write(bytes, written, bytes.length - written);
      if (!part.bytesWritten) throw problem('Could not write the PNG sequence.', 500);
      written += part.bytesWritten;
      offset += part.bytesWritten;
    }
  }
  return {
    async write(frame, png) {
      const name = Buffer.from(`frame-${String(frame).padStart(7, '0')}.png`);
      const start = offset;
      const large = start >= 0xffffffff;
      const local = Buffer.alloc(30);
      local.writeUInt32LE(0x04034b50);
      local.writeUInt16LE(20, 4);
      local.writeUInt16LE(dosTime, 10);
      local.writeUInt16LE(dosDate, 12);
      local.writeUInt32LE(crc32(png), 14);
      local.writeUInt32LE(png.length, 18);
      local.writeUInt32LE(png.length, 22);
      local.writeUInt16LE(name.length, 26);
      await append(local);
      await append(name);
      await append(png);
      const central = Buffer.alloc(46 + name.length + (large ? 12 : 0));
      central.writeUInt32LE(0x02014b50);
      central.writeUInt16LE(45, 4);
      local.copy(central, 6, 4, 30);
      central.writeUInt32LE(large ? 0xffffffff : start, 42);
      name.copy(central, 46);
      if (large) {
        central.writeUInt16LE(45, 6);
        central.writeUInt16LE(12, 30);
        central.writeUInt16LE(1, 46 + name.length);
        central.writeUInt16LE(8, 48 + name.length);
        central.writeBigUInt64LE(BigInt(start), 50 + name.length);
      }
      entries.push(central);
    },
    async finish() {
      const directory = offset;
      await append(Buffer.concat(entries));
      const size = offset - directory;
      if (directory >= 0xffffffff || entries.length >= 65535) {
        const record = Buffer.alloc(76);
        record.writeUInt32LE(0x06064b50);
        record.writeBigUInt64LE(44n, 4);
        record.writeUInt16LE(45, 12);
        record.writeUInt16LE(45, 14);
        for (const pos of [24, 32]) record.writeBigUInt64LE(BigInt(entries.length), pos);
        record.writeBigUInt64LE(BigInt(size), 40);
        record.writeBigUInt64LE(BigInt(directory), 48);
        record.writeUInt32LE(0x07064b50, 56);
        record.writeBigUInt64LE(BigInt(offset), 64);
        record.writeUInt32LE(1, 72);
        await append(record);
      }
      const end = Buffer.alloc(22);
      end.writeUInt32LE(0x06054b50);
      for (const pos of [8, 10]) end.writeUInt16LE(Math.min(entries.length, 65535), pos);
      end.writeUInt32LE(size, 12);
      end.writeUInt32LE(Math.min(directory, 0xffffffff), 16);
      await append(end);
      await file.close();
    },
    cancel: () => file.close(),
  };
}

async function sweepAbandoned(output) {
  const files = await readdir(output, { withFileTypes: true });
  for (const entry of files) {
    if (!entry.isFile() || !/^[0-9a-f-]{36}\.(part|mp4|zip)$/.test(entry.name)) continue;
    const file = path.join(output, entry.name);
    const info = await stat(file).catch(() => null);
    if (info && Date.now() - info.mtimeMs > 24 * 60 * 60 * 1000) await rm(file, { force: true });
  }
}

export function installRecording(app, projectDir) {
  const output = path.join(projectDir, '.work', 'recordings');
  const jobs = new Map();
  const starting = new Set();
  const base = '/api/recordings';
  const ready = mkdir(output, { recursive: true }).then(() => sweepAbandoned(output))
    .catch(error => console.error('Recording initialization:', error.message));
  async function cancel(job) {
    if (job.done || job.cancelled) return;
    job.cancelled = true;
    jobs.delete(job.id);
    await job.writer.cancel();
    await rm(job.partial, { force: true });
  }
  const sweep = setInterval(() => {
    for (const job of jobs.values()) {
      const expiry = job.done ? idleTime : job.next === job.start ? 90_000 : 180_000;
      if (Date.now() - job.touched < expiry || job.busy) continue;
      if (job.done) {
        jobs.delete(job.id);
        rm(job.file, { force: true }).catch(error => console.error('Export cleanup:', error.message));
      }
      else cancel(job).catch(error => console.error('Recording cleanup:', error.message));
    }
  }, 60000);
  sweep.unref();

  function route(handler) {
    return async (request, response) => {
      try {
        if (request.headers['sec-fetch-site'] === 'cross-site') throw problem('Use the editor to record.', 403);
        if (!/^[a-f0-9]{64}$/.test(request.sceneOwner || '')) throw problem('Open a studio session before exporting.', 401);
        response.set('Cache-Control', 'private, no-store');
        const id = request.params.id;
        const job = id ? jobs.get(id) : null;
        if (id && (!job || job.owner !== request.sceneOwner)) throw problem('Recording expired or cancelled.', 404);
        if (job) job.touched = Date.now();
        await handler(request, response, job);
      } catch (error) {
        if (!response.headersSent) {
          const message = error.status && error.status < 500 ? error.message : 'Export failed. Verify server storage and FFmpeg.';
          response.status(error.status || 500).json({ error: message });
        }
      }
    };
  }
  app.post(base, route(async (request, response) => {
    const settings = await options(request);
    const owner = request.sceneOwner;
    const active = [...jobs.values()].filter(job => !job.done);
    if (starting.has(owner) || active.some(job => job.owner === owner)) throw problem('Another export is running in this session.', 409);
    if (active.length + starting.size >= serverJobs) throw problem('All export slots are in use. Try again shortly.', 429);
    if (jobs.size >= 48 || [...jobs.values()].filter(job => job.owner === owner).length >= 6) {
      throw problem('Please wait for earlier exports to expire.', 429);
    }
    const id = randomUUID();
    const extension = settings.format === 'mp4' ? 'mp4' : 'zip';
    const filename = `${settings.sceneName}_${settings.start}-${settings.end}_${settings.fps}fps_${id.slice(0, 8)}.${extension}`;
    const job = { ...settings, id, owner, filename, next: settings.start, touched: Date.now(), bytes: 0,
      partial: path.join(output, id + '.part'), file: path.join(output, id + '.' + extension) };
    starting.add(owner);
    try {
      await ready;
      const volume = await statfs(output);
      if (volume.bavail * volume.bsize < 1024 ** 3) throw problem('Insufficient server storage.', 507);
      job.writer = await (settings.format === 'mp4' ? videoWriter(job) : sequenceWriter(job));
      jobs.set(id, job);
      if (response.destroyed) return cancel(job);
      response.json({ id, filename });
    } finally {
      starting.delete(owner);
    }
  }));
  app.post(base + '/:id/frame/:frame', route(async (request, response, job) => {
    if (job.busy || job.done || job.next > job.end || job.next !== Number(request.params.frame)) {
      throw problem(`Expected frame ${job.next}.`, 409);
    }
    job.busy = true;
    try {
      request.setTimeout(90_000, () => request.destroy());
      const png = await readBody(request, job.width * job.height * 5 + 1024 * 1024);
      request.setTimeout(0);
      if (!validFrame(png, job)) {
        throw problem(`Expected a ${job.width} × ${job.height} PNG frame.`);
      }
      if (job.bytes + png.length > maxBytes) throw problem('Export exceeds 8 GiB of source frames. Choose a shorter range.', 413);
      let stored = 0;
      for (const pending of jobs.values()) stored += pending.bytes;
      if (stored + png.length > maxStoredBytes) throw problem('The export queue is full. Try again shortly.', 429);
      if ((job.next - job.start) % 32 === 0) {
        const volume = await statfs(output);
        if (volume.bavail * volume.bsize < 1024 ** 3) throw problem('Insufficient server storage.', 507);
      }
      if (job.cancelled) throw problem('Recording cancelled.', 409);
      await job.writer.write(job.next, png);
      job.bytes += png.length;
      job.next++;
      response.status(204).end();
    } finally {
      job.busy = false;
    }
  }));
  app.post(base + '/:id/finish', route(async (request, response, job) => {
    if (job.busy || job.next !== job.end + 1) throw problem('All frames must arrive before encoding finishes.', 409);
    if (!job.done) {
      job.busy = true;
      try {
        await job.writer.finish();
        if (job.cancelled) throw problem('Recording cancelled.', 409);
        await rename(job.partial, job.file);
        job.done = true;
        job.bytes = (await stat(job.file)).size;
        job.writer = null;
      } finally {
        job.busy = false;
      }
    }
    response.json({ filename: job.filename, url: `/scene${base}/${job.id}/download`, frames: job.next - job.start });
  }));
  app.get(base + '/:id/download', route(async (request, response, job) => {
    if (!job.done) throw problem('Export is still rendering.', 409);
    response.download(path.basename(job.file), job.filename, { root: output });
  }));
  app.delete(base + '/:id', route(async (request, response, job) => {
    await cancel(job);
    response.status(204).end();
  }));
}
