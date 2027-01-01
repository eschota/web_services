export function base64(array) {
  const bytes = new Uint8Array(array.buffer, array.byteOffset, array.byteLength);
  const chunks = [];
  // Multiples of three keep individual base64 chunks composable.
  for (let i = 0; i < bytes.length; i += 24576) {
    chunks.push(btoa(String.fromCharCode(...bytes.subarray(i, i + 24576))));
  }
  return chunks.join('');
}

export function from64(text) {
  const bytes = atob(text);
  const array = new Uint8Array(bytes.length);
  for (let i = 0; i < bytes.length; i++) array[i] = bytes.charCodeAt(i);
  return array;
}

export async function encode(array) {
  if (typeof CompressionStream === 'undefined') return base64(array);
  const compressed = new Blob([array]).stream().pipeThrough(new CompressionStream('deflate'));
  const data = await new Response(compressed).arrayBuffer();
  return 'z:' + base64(new Uint8Array(data));
}

export async function decode(text) {
  if (!text.startsWith('z:')) return from64(text);
  const bytes = from64(text.slice(2));
  const unpacked = new Blob([bytes]).stream().pipeThrough(new DecompressionStream('deflate'));
  return new Uint8Array(await new Response(unpacked).arrayBuffer());
}
