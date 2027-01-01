# Real Scene

Open [the empty cathedral](https://autorig.online/scene) and use **Import** or drop a model into the viewport. Rigged GLB and glTF files open as characters. Use **Add → Import character** for other character formats. Scenes and uploaded assets are scoped to this browser's private session. Saving gives the scene a URL. The URL is usable with the same session cookie.

## Editing shots

Select a character or model to edit its sockets. Add multiple files in order, adjust offsets in metres, reorder layers and toggle their visibility independently. Hair and hair accessories are separate choices. In selection mode, point at a switchable part and turn the wheel. The orange silhouette follows its replacement. Double-click a model to frame the visible geometry. Pan with the middle or right mouse button. The shaded sides of the viewport show overscan beyond the 16:9 output. Keep the pointer in place to cycle items even after a sleeve or a hem changes shape. Alt + wheel zooms through the selection.

Use **Camera from view** to save the viewport, **K** to add a key, or enable **Auto Key**. Changes to the motion clip insert a stepped key with its own playback and retarget options. Select a joint for pose offsets. Space starts playback. The arrow keys step one frame. Ctrl + drag duplicates a key.

For the owner's Sura v2 package, import the prepared GLB and select **Cathedral prayer** in Motion. This creates a separate camera and writes the actor's motion track for the standing to kneeling transition from frames 1 through 150. The camera follows her face, descends to 0.2 m at frame 300 and changes from 24 to 200 mm through frame 450. The pre-existing camera stays available. Reapplying the action replaces that take's motion and camera keys. Undo restores them.

## From blocking to rendered takes

For **Flying kick**, select the imported Sura v2 actor and click the shot button in Motion. The run, forward jump, strike and recovery use four source recordings from TopDown3DController. The action slows to 0.003× through frames 186–315 while the camera makes a complete orbit. The project frame rate remains 30 fps. With a cathedral in the scene, the run follows the centre of the nave carpet.

Use **Nodes → Use flying kick prompts** to seed this take or enter your own text in the AI prompt field. When you stop editing, each prompted key captures a 1280×720 colour reference and linear camera depth. Qwen Image Edit receives both images, the second one as a depth reference. It does not receive a dedicated depth ControlNet. A SHA-256 digest covers the prompt, seed, camera, shot time, character pose and animation settings, visible scene contents, attachments, materials and lighting. No prompt means no automatic request. Returning to the same digest uses the cached result. In the prompted view, orbit edits are recorded into camera keys even when Auto Key is off.

Drag a thumbnail to move an AI prompt or Ctrl + drag to duplicate it. Keys are re-evaluated at their new time. The **Auto** switch controls video generation from adjacent finished images. MiniMax H3 is the default for every interval, including shorter intervals. LTX runs only after explicit selection. Both take the first and last frames. The monitor retimes longer source clips to their timeline intervals. Click a thumbnail or a video bar to view the result in the right-hand monitor. Sync maps source time to the frame interval. Slow shots can diverge between two image anchors, especially on a full orbit. The generation queue is browser driven. Keep the editor open to submit follow-up intervals. Farm receipts and returned media links are retained in the saved scene, and unfinished submissions resume polling on reopening.

**Record → Export → Open in Nodes** sends the rendered 3D clip into a fresh Media input. An uploaded clip alone does not make a first/last-frame checkpoint follow intermediate frames. Direct motion transfer needs a video-control worker. The external fal H3 Max 3D endpoint is a separate paid service and is not automatically called.

Sura visibility changes never bake over an imported map. If the last upper or lower layer is removed on this human package, the viewport displays the pose pass until a complete outfit is available. The editor does not manufacture replacement clothing, paint skin, or rewrite a source mesh to resolve intersections.

## Portable GLB variants

Use individual nodes for swappable models. Shared clothing should already be weighted to the character skeleton. Rigid objects can also follow a joint or an empty using Sockets. A node's glTF extras can look like this.

```json
{"realScene":{"slot":"wings","variant":"feathers","active":true}}
```

Use the same slot and variant on every node that belongs to one item. A second item such as fins uses the same slot and a different variant. Multiple items can be active. The flat keys realSceneSlot, realSceneVariant and realSceneActive are also supported. For plain-viewer compatibility, a parent can list unattached leaf mesh node indices in extras.realScene.optionalChildren. Real Scene adds these to that parent when parsing.

With no metadata, names such as Hair_A and Hair_B are suggestions. Accept a suggestion or use the Variants panel to group individual nodes manually. Assignments and selections persist in the saved scene. A single fused surface needs to be separated into parts in a DCC tool before independent switching is possible. Arbitrary anatomy does not need a humanoid skeleton for this feature. The prayer animation uses Sura's calibrated rig.

## Nodes and lighting

**Nodes → Keyframes to Nodes** renders two to six chosen frames and prepares a new editable graph with image processing, first/last-frame video generation and merging. Check the graph before starting a render. Scene references expire in six hours. Motion transfer depends on the active render workers. The comparison player uses a 15-second example with four AI anchors. In-between motion and details are estimates and can drift.

**Lighting → Bake lightmaps** operates on static surfaces. Unity bridge scripts are in tools/unity. The exchange includes geometry, PBR factors and textures, UVs, lights and colour lightmaps. It does not preserve animation, rigs, directional maps or arbitrary Unity shaders.

## Source layout

Install dependencies with `npm ci`, run `node --test tests/*.test.mjs`, and build with `npm run build`. Serve the web bundle and scoped API using server.mjs behind the /scene reverse proxy. The service listens on loopback. FFmpeg is required for server recording and media references.

The owner art is maintained separately. The private workspace uses the SuraProject v2 source archives and RealVolumetric sample. Run tools/sura_prepare.py, tools/autorig_sources.py and tools/cathedral_export.py and node tools/kick-motion.mjs with the local source libraries installed. Keep the authored previews, camera probe and demo media from the deployment asset bundle. Run tools/audit_assets.py to compare all 30 original texture payloads and the attributes of 25 imported primitives byte for byte, verify the skeleton and update reuse-manifest.json. The Git mirror contains source, tests and provenance. It excludes owner model binaries, renders, recorded clips, browser data and uploaded scenes.

