import { ArrayBufferTarget, Muxer } from 'mp4-muxer';
import { sendToNodes } from './sendToNodes.js';
import './record.css';

const endpoint = '/scene/api/recordings';
const presets = {
  hd: [1280, 720],
  full: [1920, 1080],
  ultra: [3840, 2160],
  vertical: [1080, 1920],
  square: [1080, 1080],
};

async function request(url, options) {
  const response = await fetch(url, options);
  if (response.status === 204) return;
  const body = await response.json().catch(() => null);
  if (!response.ok || !body) throw new Error(body?.error || `Export failed (HTTP ${response.status}).`);
  return body;
}

export async function createBrowserWriter(settings) {
  if (!globalThis.VideoEncoder || !globalThis.VideoFrame || settings.format !== 'mp4') return null;
  const { width, height, fps } = settings;
  const bitrate = Math.min(65000000, Math.max(2500000, Math.round(width * height * fps * .24)));
  // Keep the memory-muxed output bounded for long clips.
  if (bitrate * (settings.end - settings.start + 1) / fps / 8 > 400 * 1024 * 1024) return null;
  const config = {
    width, height, framerate: fps, bitrate,
    codec: width * height > 1920 * 1080 || fps > 60 ? 'avc1.640034' : 'avc1.64002a',
    avc: { format: 'avc' },
  };
  const supported = await VideoEncoder.isConfigSupported(config).catch(() => null);
  if (!supported?.supported) return null;
  const target = new ArrayBufferTarget();
  const muxer = new Muxer({
    target, video: { codec: 'avc', width, height, frameRate: fps }, fastStart: 'in-memory',
  });
  let failure;
  const encoder = new VideoEncoder({
    output(chunk, meta) {
      try { muxer.addVideoChunk(chunk, meta); } catch (error) { failure = error; }
    },
    error(error) { failure = error; },
  });
  try { encoder.configure(config); } catch {
    encoder.close();
    return null;
  }
  const timestamp = i => Math.round(i * 1e6 / fps);
  const filename = settings.sceneName.replace(/[\\/:*?"<>|]+/g, '-').slice(0, 80) || 'Scene';
  return {
    label: 'Local H.264',
    async write(canvas, frame, signal) {
      const i = frame - settings.start;
      while (encoder.encodeQueueSize > 4 && !failure) {
        signal.throwIfAborted();
        await new Promise(resolve => setTimeout(resolve, 12));
      }
      if (failure) throw failure;
      const sample = new VideoFrame(canvas, {
        timestamp: timestamp(i), duration: timestamp(i + 1) - timestamp(i), alpha: 'discard',
      });
      try { encoder.encode(sample, { keyFrame: i % (fps * 2) === 0 }); } finally { sample.close(); }
    },
    async finish() {
      await encoder.flush();
      if (failure) throw failure;
      encoder.close();
      muxer.finalize();
      return {
        url: URL.createObjectURL(new Blob([target.buffer], { type: 'video/mp4' })),
        filename: `${filename}_${settings.start}-${settings.end}_${fps}fps.mp4`,
      };
    },
    cancel() {
      if (encoder.state !== 'closed') encoder.close();
    },
  };
}

async function serverWriter(settings) {
  const job = await request(endpoint, {
    method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(settings),
  });
  const url = endpoint + '/' + job.id;
  return {
    label: settings.format === 'png' ? 'PNG sequence' : 'Server H.264',
    async write(canvas, frame, signal) {
      const png = await new Promise((resolve, reject) => canvas.toBlob(blob => {
        if (!blob) reject(new Error('Canvas snapshot failed. Try a smaller resolution.'));
        else resolve(blob);
      }, 'image/png'));
      return request(url + '/frame/' + frame, { method: 'POST', body: png, signal });
    },
    finish(signal) { return request(url + '/finish', { method: 'POST', signal }); },
    cancel() { return fetch(url, { method: 'DELETE', keepalive: true }).catch(() => {}); },
  };
}

function dialogMarkup() {
  return `
    <form class="rs-record-card">
      <header><h2 id="rs-record-title">Export video</h2>
        <button type="button" class="rs-record-x" aria-label="Close export dialog" data-action="close">
          <svg width="17" height="17" viewBox="0 0 20 20" fill="none" stroke="currentColor" stroke-width="1.7">
            <path d="m4 4 12 12M16 4 4 16"/>
          </svg>
        </button>
      </header>
      <fieldset>
        <label class="rs-record-wide">Format
          <select name="format">
            <option value="mp4">MP4 · H.264</option>
            <option value="png">PNG sequence · ZIP</option>
          </select>
        </label>
        <label class="rs-record-wide">Resolution
          <select name="preset">
            <option value="full">Full HD · 1920 × 1080</option>
            <option value="hd">HD · 1280 × 720</option>
            <option value="ultra">4K · 3840 × 2160</option>
            <option value="vertical">Vertical · 1080 × 1920</option>
            <option value="square">Square · 1080 × 1080</option>
            <option value="native">Viewport</option>
            <option value="custom">Custom</option>
          </select>
        </label>
        <div class="rs-record-dimensions rs-record-wide" hidden>
          <label>Width<input type="number" name="width" min="16" max="4096" required></label>
          <label>Height<input type="number" name="height" min="16" max="4096" required></label>
        </div>
        <label>First frame<input type="number" name="start" required></label>
        <label>Last frame<input type="number" name="end" required></label>
        <label>FPS<input type="number" name="fps" min="1" max="240" required></label>
        <label class="rs-record-wide rs-record-select">Encoder
          <select name="encoder">
            <option value="auto">Automatic · prefer this device</option>
            <option value="browser">This device · WebCodecs</option>
            <option value="server">Server · FFmpeg</option>
          </select>
        </label>
      </fieldset>
      <div class="rs-record-summary" aria-live="polite"></div>
      <progress hidden max="1" value="0" aria-label="Frames exported"></progress>
      <div class="rs-record-message" role="status" hidden></div>
      <footer>
        <button type="button" data-action="cancel">Cancel</button>
        <button type="button" data-action="nodes" title="Import this video into a new Nodes graph" hidden>Open in Nodes</button>
        <a class="rs-record-primary" download hidden>Download</a>
        <button type="submit" class="rs-record-primary">Export</button>
      </footer>
    </form>`;
}

export function showRecorder({ canvas, frame, start, end, fps, sceneName, begin, renderFrame, finish }) {
  if (document.querySelector('dialog.rs-record')) return;
  const dialog = document.createElement('dialog');
  dialog.className = 'rs-record';
  dialog.setAttribute('aria-labelledby', 'rs-record-title');
  dialog.innerHTML = dialogMarkup();
  document.body.append(dialog);
  const form = dialog.querySelector('form');
  const control = key => form.elements.namedItem(key);
  const summary = form.querySelector('.rs-record-summary');
  const message = form.querySelector('.rs-record-message');
  const cancel = form.querySelector('[data-action="cancel"]');
  const close = form.querySelector('[data-action="close"]');
  const submit = form.querySelector('button[type="submit"]');
  const download = form.querySelector('a[download]');
  const nodes = form.querySelector('[data-action="nodes"]');
  const progress = form.querySelector('progress');
  const fieldset = form.querySelector('fieldset');
  const initial = canvas.width && canvas.height ? [canvas.width, canvas.height] : presets.full;
  const native = initial.map(n => Math.max(16, n - n % 2));
  control('preset').querySelector('[value="native"]').textContent = `Viewport · ${native.join(' × ')}`;
  for (const key of ['start', 'end']) {
    control(key).min = start;
    control(key).max = end;
    control(key).value = key === 'start' ? start : end;
  }
  control('fps').value = fps;
  let active;
  let writer;
  let blobUrl;
  let total;
  let settings;
  function update() {
    const preset = control('preset').value;
    const format = control('format').value;
    const dimensions = preset === 'native' ? native : presets[preset];
    if (dimensions) {
      control('width').value = dimensions[0];
      control('height').value = dimensions[1];
    }
    form.querySelector('.rs-record-dimensions').hidden = preset !== 'custom';
    form.querySelector('.rs-record-select').hidden = format === 'png';
    const number = key => control(key).valueAsNumber;
    settings = {
      sceneName: sceneName || 'Scene', start: number('start'), end: number('end'), fps: number('fps'),
      width: number('width'), height: number('height'), format,
    };
    total = settings.end - settings.start + 1;
    const valid = form.checkValidity() && total > 0 && total <= 9000 &&
      settings.width * settings.height <= 4096 * 2160 &&
      (format === 'png' || !(settings.width % 2 || settings.height % 2));
    submit.disabled = !valid;
    if (!valid) {
      summary.textContent = total <= 0 || total > 9000 ? 'Choose a valid range of up to 9,000 frames.' :
        'Check the dimensions and FPS. MP4 requires even dimensions, up to DCI 4K.';
      return;
    }
    summary.textContent = `${total.toLocaleString()} ${total === 1 ? 'frame' : 'frames'} · ${(total / settings.fps).toFixed(2)} s · ${settings.width} × ${settings.height}`;
  }
  function dismiss() {
    if (!active) return dialog.close();
    active.abort();
    cancel.disabled = true;
    message.textContent = 'Stopping export…';
  }
  function pageHide() {
    if (active) {
      active.abort();
      writer?.cancel();
    }
  }
  window.addEventListener('pagehide', pageHide);
  dialog.addEventListener('cancel', event => { event.preventDefault(); dismiss(); });
  dialog.addEventListener('close', () => {
    window.removeEventListener('pagehide', pageHide);
    if (blobUrl) setTimeout(() => URL.revokeObjectURL(blobUrl), 30000);
    dialog.remove();
  });
  close.addEventListener('click', dismiss);
  cancel.addEventListener('click', dismiss);
  nodes.addEventListener('click', async () => {
    nodes.disabled = true;
    message.classList.remove('rs-record-error');
    message.textContent = 'Opening a new Nodes graph…';
    try {
      const media = fetch(download.href).then(async response => {
        if (!response.ok) throw new Error('The video has expired. Export it again to send it to Nodes.');
        return response.blob();
      });
      await sendToNodes(media, download.download);
      message.textContent = 'Video imported into a new Nodes graph.';
    } catch (error) {
      message.classList.add('rs-record-error');
      message.textContent = error.message;
    } finally {
      nodes.disabled = false;
    }
  });
  form.addEventListener('input', update);
  form.addEventListener('submit', async event => {
    event.preventDefault();
    if (active || submit.disabled || submit.hidden) return;
    update();
    if (submit.disabled) return;
    active = new AbortController();
    const { signal } = active;
    const mode = control('encoder').value;
    fieldset.disabled = true;
    submit.hidden = true;
    close.disabled = true;
    progress.hidden = false;
    progress.value = 0;
    message.classList.remove('rs-record-error');
    message.hidden = false;
    message.textContent = 'Preparing export…';
    let begun = false;
    let complete = false;
    try {
      const local = settings.format === 'mp4' && mode !== 'server' ? await createBrowserWriter(settings) : null;
      if (!local && settings.format === 'mp4' && mode === 'browser') {
        throw new Error('The device cannot encode this size or duration. Choose Automatic or Server.');
      }
      writer = local || await serverWriter(settings);
      signal.throwIfAborted();
      begun = true;
      await begin(settings.width, settings.height);
      if (canvas.width !== settings.width || canvas.height !== settings.height) {
        throw new Error(`The renderer returned ${canvas.width} × ${canvas.height}. Try a smaller size.`);
      }
      const started = performance.now();
      let yielded = started;
      for (let current = settings.start; current <= settings.end; current++) {
        signal.throwIfAborted();
        await renderFrame(current);
        signal.throwIfAborted();
        await writer.write(canvas, current, signal);
        const count = current - settings.start + 1;
        progress.value = count / total;
        const remaining = Math.ceil((performance.now() - started) * (total - count) / count / 1000);
        const eta = count > 2 && remaining > 0 ? ` · ${Math.trunc(remaining / 60)}:${String(remaining % 60).padStart(2, '0')} left` : '';
        message.textContent = `${writer.label} · Frame ${count} of ${total}${eta}`;
        if (performance.now() - yielded > 72) {
          await new Promise(resolve => setTimeout(resolve, 0));
          yielded = performance.now();
        }
      }
      signal.throwIfAborted();
      message.textContent = 'Finalizing file…';
      const result = await writer.finish(signal);
      if (result.url.startsWith('blob:')) blobUrl = result.url;
      signal.throwIfAborted();
      download.href = result.url;
      download.download = result.filename;
      download.hidden = false;
      nodes.hidden = settings.format !== 'mp4';
      const nodesLimit = total / settings.fps > 16.4;
      nodes.disabled = nodesLimit;
      if (nodesLimit) nodes.title = 'Nodes accepts up to 16.4 seconds. Export a shorter range to send it.';
      message.textContent = 'Export ready · ' + result.filename;
      if (nodesLimit && !nodes.hidden) message.textContent += ' · Nodes accepts up to 16.4 seconds.';
      complete = true;
      cancel.textContent = 'Close';
      download.click();
    } catch (error) {
      if (!signal.aborted) {
        message.classList.add('rs-record-error');
        message.textContent = error.message || 'Could not export the video.';
      }
    } finally {
      try {
        if (!complete) await writer?.cancel();
      } finally {
        try {
          if (begun) await finish(frame);
        } finally {
          writer = null;
          active = null;
          cancel.disabled = false;
          close.disabled = false;
          if (!complete) {
            fieldset.disabled = false;
            submit.hidden = false;
            progress.hidden = true;
          }
          if (signal.aborted) dialog.close();
        }
      }
    }
  });
  update();
  dialog.showModal();
  control('format').focus();
  return dialog;
}
