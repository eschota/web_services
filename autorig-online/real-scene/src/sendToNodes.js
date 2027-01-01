import { attachNodesBridge, checkedReference } from '../deploy/nodes-bridge.js';

function waitForNodes(target, nonce) {
  return new Promise((resolve, reject) => {
    const deadline = Date.now() + 45000;
    function inspect() {
      try {
        if (target.closed) throw new Error('The new Nodes tab was closed.');
        if (Date.now() > deadline) throw new Error('Nodes did not finish opening. Check your connection.');
        if (target.location.href !== 'about:blank' && target.location.pathname !== '/scene/transfer.html') {
          const url = new URL(target.location.href);
          if (url.origin !== location.origin || url.pathname !== '/nodes' ||
              url.searchParams.get('fromScene') !== nonce || url.searchParams.has('g') || url.searchParams.has('avatar')) {
            throw new Error('The new tab left the Scene import page.');
          }
          const host = target.AINodesHost;
          // The graph host exists before boot(). Wait for the service catalogue
          // and the first template to finish, otherwise boot replaces our node.
          if (host?.load && host?.elementFor && host?.signature && target.document.querySelector('#templates .tmpl')) {
            if (host.graphId()) throw new Error('The new Nodes tab already has an open graph.');
            resolve(attachNodesBridge(target, nonce));
            return;
          }
        }
      } catch (error) {
        reject(error);
        return;
      }
      setTimeout(inspect, 100);
    }
    inspect();
  });
}

function checkedMedia(blob, kind) {
  if (!(blob instanceof Blob) || !blob.size || !/^(image\/png|video\/mp4)$/.test(blob.type) ||
      (kind && !blob.type.startsWith(kind + '/'))) {
    throw new Error('Choose a PNG or MP4 export.');
  }
  const limit = blob.type === 'video/mp4' ? 100 : 12;
  if (blob.size > limit * 1024 ** 2) throw new Error(`Nodes supports files up to ${limit} MiB for this format.`);
  return blob;
}

async function mediaReference(blob) {
  const response = await fetch('/scene/api/references', {
    method: 'POST', body: blob, headers: { 'Content-Type': blob.type },
  });
  const result = await response.json().catch(() => null);
  if (!response.ok || !result?.url) throw new Error(result?.error || 'Could not prepare the Nodes reference.');
  const reference = checkedReference(result.url);
  const ext = blob.type === 'image/png' ? '.png' : '.mp4';
  if (!reference.endsWith(ext)) throw new Error('Incorrect media type returned for the Nodes reference.');
  return reference;
}

async function transfer(payload) {
  const nonce = crypto.randomUUID();
  const url = new URL('/nodes', location.origin);
  url.searchParams.set('fromScene', nonce);
  const waiting=new URL('/scene/transfer.html',location.origin);
  waiting.hash=nonce;
  const target = window.open(waiting.href, '_blank');
  if (!target) {
    payload.catch(() => {});
    throw new Error('Allow a new tab for Nodes, then try again.');
  }
  let detach;
  let channel;
  let timer;
  try {
    // Hold a dedicated same-origin loading tab. Nodes initializes user settings
    // as it boots and can change its draft signature during a long video upload.
    const data = await payload;
    if (target.closed) throw new Error('The new Nodes tab was closed.');
    const media = {};
    for (const key of ['image', 'video', 'blob', 'portrait']) {
      if (data[key]) media[key] = await mediaReference(data[key]);
    }
    if(data.frames){
      media.frames=[]
      media.depths=[]
      media.portraits=[]
      media.contexts=[]
      const seen=new Map()
      for(const [i,frame] of data.frames.entries()){
        if(target.closed)throw new Error('The loading tab was closed.')
        if(target.location.href===waiting.href){
          const note=target.document.querySelector('p')
          if(note)note.textContent='Preparing keyframe '+(i+1)+' of '+data.frames.length+'…'
        }
        media.frames.push(await mediaReference(checkedMedia(frame.rgb||frame,'image')))
        if(frame.depth)media.depths.push(await mediaReference(checkedMedia(frame.depth,'image')))
        if(frame.portrait&&!seen.has(frame.portrait))seen.set(frame.portrait,await mediaReference(checkedMedia(frame.portrait,'image')))
        media.portraits.push(seen.get(frame.portrait)||null)
        media.contexts.push({view:frame.view,guide:frame.referenceGuide||''})
      }
    }
    if(target.closed || target.location.href!==waiting.href){
      throw new Error('The loading tab was closed or changed before import.');
    }
    target.location.replace(url.href);
    detach=await waitForNodes(target,nonce);
    channel = new MessageChannel();
    return await new Promise((resolve, reject) => {
      const deadline = Date.now() + 180000;
      timer = setInterval(() => {
        if (target.closed) reject(new Error('The Nodes tab was closed during import.'));
        else if (Date.now() > deadline) reject(new Error('Nodes did not confirm the import. Check the new tab.'));
      }, 500);
      channel.port1.onmessage = ({ data }) => {
        if (data?.ok) resolve(true);
        else reject(new Error(data?.message || 'Nodes could not import this file.'));
      };
      target.postMessage({ type: 'real-scene:media', nonce, ...data, ...media }, location.origin, [channel.port2]);
    });
  } catch(error){
    if(!target.closed && target.location.href===waiting.href)target.close();
    throw error;
  } finally {
    clearInterval(timer);
    channel?.port1.close();
    detach?.();
  }
}

// Open the destination during the original click, before awaiting the recorded Blob.
export function sendToNodes(blobOrPromise, filename = 'Real Scene.png') {
  return transfer(Promise.resolve(blobOrPromise).then(blob => ({ filename, blob: checkedMedia(blob) })));
}

export function sendShotsToNodes({frames, times, prompt, filename, photo, stillPrompts, scenePrompt, portrait, approvedForVideo=false}){
  return transfer(Promise.all([frames,portrait]).then(([items,portrait])=>({frames:items,times,prompt,filename,photo,stillPrompts,scenePrompt,portrait,approvedForVideo})))
}

export function sendBlockingToNodes({ image, video, prompt = '', channel = 'pose', frameCount = 97, photo = false,
  filename = 'Real Scene.mp4' }) {
  return transfer(Promise.all([image, video]).then(([still, motion]) => {
    const frames = Math.max(9, Math.min(393, Math.round((Number(frameCount) - 1) / 8) * 8 + 1));
    if (!Number.isFinite(frames)) throw new Error('Choose a valid frame count.');
    if (!['pose', 'depth', 'canny'].includes(channel)) throw new Error('Choose Pose, Depth or Canny.');
    return {
      filename, image: checkedMedia(still, 'image'), video: checkedMedia(motion, 'video'),
      prompt: String(prompt), channel, frameCount: frames, photo,
    };
  }));
}
