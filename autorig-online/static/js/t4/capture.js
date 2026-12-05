// Preview capture page: /static/capture4.html?run=<run>. The farm's capture script opens it, waits for
// window.autorigCapture4.ready and asks for frames (shot): the same viewer the task page shows, one frame per call.
// Owner 2026-11-29: the original rig file, never a light copy (no ?view).
import { createViewer } from './viewer.js';

const q = new URLSearchParams(location.search);
const run = String(q.get('run') || '');
const cap = { ready: false, error: null, clips: [], clip: null, duration: 0, front: '+z', shot: null };
window.autorigCapture4 = cap;

const ORDER = [/^run(ning)?$/i, /run/i, /gallop/i, /trot/i, /^walk(ing)?$/i, /walk/i, /fly|flap|swim|slither|crawl|hop/i, /idle/i];

(async () => {
  try {
    const lab = String(q.get('glb') || '');               // a lab build for review: ?glb=/static/lab/<name>.glb
    const isLab = /^\/static\/lab\/[\w.-]+\.glb$/.test(lab);
    if (!isLab && !/^[0-9a-f]{20}$/.test(run)) throw new Error('no run');
    const base = `/api/mt/files/${run}/rig/`;
    const viewer = createViewer(document.getElementById('v'));
    const rig = isLab ? null : await fetch(`${base}rig.json`).then((r) => (r.ok ? r.json() : null)).catch(() => null);
    await viewer.load(isLab ? lab : `${base}rigged.glb`, { rigged: true, intro: 'none' });
    const fa = rig && (rig.forward_axis || (rig.body && rig.body.forward_axis));   // rig.json keeps it at the top level
    const front = fa ? String(fa) : '+z';
    viewer.setFront(front);
    if (q.get('look')) viewer.setLook(String(q.get('look')));   // a review clip in one of the looks
    cap.front = front;
    cap.clips = viewer.clips;
    cap.face = viewer.isFace;                             // a face rig: the review clip frames the face
    let pick = null;
    for (const re of ORDER) { pick = cap.clips.find((c) => re.test(c.name)); if (pick) break; }
    pick = pick || cap.clips[0] || null;
    cap.clip = pick ? pick.name : null;
    cap.duration = pick ? pick.duration : 0;
    cap.shot = (o) => viewer.shot(Object.assign({ clip: cap.clip }, o || {}));
    cap.ready = true;
  } catch (e) {
    cap.error = String((e && e.message) || e);
  }
})();
