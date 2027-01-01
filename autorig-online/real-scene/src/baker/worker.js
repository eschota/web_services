import { traceAtlas } from './trace.js';

self.onmessage = async ({ data }) => {
  try {
    const result = await traceAtlas(data, (fraction, label) => self.postMessage({ fraction, label }));
    self.postMessage({ result }, [result.rgba.buffer, ...result.uvs.map(uv => uv.buffer)]);
  } catch (error) {
    self.postMessage({ error: error.message });
  }
};
