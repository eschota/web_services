# Real Scene

Open [the empty cathedral](https://autorig.online/scene) and use **Import** or drop a model into the viewport. Rigged GLB and glTF files open as characters. Use **Add → Import character** for other character formats. Scenes and uploaded assets are scoped to this browser's private session. Saving gives the scene a URL. The URL is usable with the same session cookie.

## Editing shots

Select a character or model to edit its sockets. Add multiple files in order, adjust offsets in metres, reorder layers and toggle their visibility independently. Hair and hair accessories are separate choices. Use the Outfit palette or the thumbnails in Inspector to change one part at a time. Select Stack items to add a layer, or use the × on a worn item to remove it. The mouse wheel controls zoom. Double-click a model to frame it, and pan with the middle or right mouse button. The shaded sides of the viewport show overscan beyond the 16:9 output.

Click the focal length in the viewport to enter a value from 8 to 600 mm. Drag it to adjust with the mouse. Click its diamond to record or remove a lens key independently of position and target. With existing lens animation, a change between keys is a preview until committed, unless Auto Key is active or the current frame has an AI prompt.

Use **Camera from view** to save the viewport, **K** to add a key, or enable **Auto Key**. Changes to the motion clip insert a stepped key with its own playback and retarget options. Select a joint for pose offsets. Space starts playback. The arrow keys step one frame. Ctrl + drag duplicates a key.

For the owner's Sura v2 package, import the prepared GLB and select **Cathedral prayer** in Motion. This creates a separate camera and writes the actor's motion track for the standing to kneeling transition from frames 1 through 149. The camera follows her face, descends to 0.2 m at frame 300 and changes from 24 to 200 mm through frame 450. The pre-existing camera stays available. Reapplying the action replaces that take's motion and camera keys. Undo restores them.

## From blocking to rendered takes

For **Flying kick**, select the imported Sura v2 actor and click the shot button in Motion. The run, forward jump, strike and recovery use four source recordings from TopDown3DController. The actor is held at the peak pose on frames 177–324 inclusive. The camera travels along a 360° arc with a fixed 4.07 m radius and a 32.8 mm lens. It eases through both endpoints. The same animation clock freezes skinned motion, secondary hair and cloth motion, and time-based lighting. Moving a camera key restores manual control over the affected intervals. The project frame rate remains 30 fps. With a cathedral in the scene, the run follows the centre of the nave carpet.

## Still image review

Open the project menu and choose **New take from this scene** to keep the existing models, cameras, lights and animation without carrying over the previous AI track. Use **Scene prompt** for the location, photographic style and wardrobe. The three strength sliders control the layout, photographic reference and depth guidance. The sliders on a selected timeline key open its individual settings. Override the three strengths, seed and framing instruction there to revise a close-up without changing a wide shot. The scene prompt can override wardrobe without changing the GLB. Select a prompt in the timeline to edit the action tied to its frame.

**Photo references → All views** is available on imported models and characters. Add images by dropping them in the appropriate slot or importing a selection at once. Recognized stems include front, back, left, right, top, bottom, perspective, threeQuarter and face. A suffix such as right-34 or face-2 distinguishes multiple inputs. Set the description of each object here. The diamond pins a choice to a frame and the References track stores stepped overrides. Choosing Auto at a later frame resumes camera-driven selection. **Auto by view** on a single AI key also overrides an earlier pinned shot. Sura's camera-facing side is computed in the moving actor's local space. The lower-left badge names the photo angle actually selected. Available left and right obliques take priority over a generic three-quarter view. The method accounts for the actor transform and the built-in kick trajectory. It does not track independent head turns inside arbitrary imported clips. The one-original option selects a single picture for a character instead of pairing the angle with a portrait. Unavailable angles use a fallback. Multiple objects can share the reference input via a labeled mapping to a contact sheet.

Type the action for this instant in the lower-left viewport field. Open **Keyframe inputs** to include or exclude the scene direction, depth, each object's text and photos. Use Auto by view or check the exact photos for that key. By default only Z-depth (weight 0.8) and the selected appearance photographs are sent to Qwen. The grayscale input provides framing, pose and distance. The photographic lighting and set come from the prompt. The matching view and photo selection are shown in input order. To use the original colour guide, enable **RGB 3D**. The optional **Replace background** mask and colour blur are available in that mode. Depth and colour can be used together. At least one camera guide remains active.

The studio uses Nodes **Draft ¼** during development. RGB and depth are captured at 448 × 252 to keep the 16:9 field of view. Qwen uses 448 × 256 after its size rounding. The native Nodes graph retains the base 1792 × 1008 dimensions and scales them once at submission. Existing final images and uploaded originals retain their resolution. The viewport shows the selected view, countdown, farm position, worker and completion. It only shows a percentage when the worker reports measurable progress.

When you stop editing, the studio waits 2.5 seconds before sending a prompted frame to Qwen Edit. A blank prompt keeps the choices as a draft. The digest covers the prompt, seed, camera, lighting, poses, visible models and active inputs. Completed images can be reused. The list icon with a count beside the timeline prompt clears waiting images for this scene. It leaves running jobs on their workers. In Nodes use **Your recent renders → Cancel this graph's queue** for a graph that has waiting jobs.

Completed variations are shown as small thumbnails in the upper right of the viewport. Choose one to restore its image, seed and shot direction without submitting another job. The studio clears video approval when the active variation changes. Changes to the camera or cast start a new group.

On a completed key, drag the A/B divider to compare the camera view and image. Press **B** to toggle the comparison. The toolbar menu offers vertical and horizontal wipes, an opacity overlay, either source alone and a side swap. The divider and editor controls are excluded from guide captures.

Drag a thumbnail to move a prompt or Ctrl + drag to duplicate it. Orbit edits on a prompted frame write camera keys even when Auto Key is off. Use the check mark to approve a finished image. A changed image loses approval. Video submission stays disabled until every prompted key in the take has been approved and there are at least two keys. Auto video is off on load. Enabling it is a separate choice. Before approval, the interactive Nodes graph contains image processing only. The right monitor previews selected results. New video intervals default to MiniMax H3, including short intervals. The other model is opt-in only. The browser conforms the timing of the delivered clip to the scene interval. The filmstrip button in the preview header plays the finished sequence from frame one. A matching mastered MP4 plays with audio at normal speed. A changed key or segment invalidates the master and restores individual clip playback.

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

**Nodes → Keyframes to Nodes** supports one to twelve keys. It joins scene, object and frame direction as editable text nodes. After image approval it can generate the first/last-frame video graph and merge the output. Check the graph before starting a render. Scene references expire in six hours. Motion transfer depends on the active render workers. The comparison player uses a 15-second example with four AI anchors. In-between motion and details are estimates and can drift.

**Lighting → Bake lightmaps** operates on static surfaces. Unity bridge scripts are in tools/unity. The exchange includes geometry, PBR factors and textures, UVs, lights and colour lightmaps. It does not preserve animation, rigs, directional maps or arbitrary Unity shaders.

## Source layout

Install dependencies with `npm ci`, run `node --test tests/*.test.mjs`, and build with `npm run build`. Serve the web bundle and scoped API using server.mjs behind the /scene reverse proxy. The service listens on loopback. FFmpeg is required for server recording and media references.

The owner art is maintained separately. The private workspace uses the SuraProject v2 source archives and RealVolumetric sample. Run tools/sura_prepare.py, tools/autorig_sources.py and tools/cathedral_export.py and node tools/kick-motion.mjs with the local source libraries installed. Keep the authored previews, camera probe and demo media from the deployment asset bundle. Run tools/audit_assets.py to compare all 30 original texture payloads and the attributes of 25 imported primitives byte for byte, verify the skeleton and update reuse-manifest.json. The Git mirror contains source, tests and provenance. It excludes owner model binaries, renders, recorded clips, browser data and uploaded scenes.

## Locked orbit review

The shot uses a single moving camera, the original animated Sura geometry, an opaque film wardrobe and a fixed, candlelit reconstruction of the cathedral. The wardrobe and set are separate render assets, and the actor’s source GLB is unchanged. The full 450 frames are rendered with Blender Cycles. The saved MiniMax version is available for comparison in the preview header. Switching between A and B keeps the current frame, playback state and matching audio. It does not submit a render. The comparison is only available while the current sequence still matches its saved master.

The orbit tools in `tools/` export the skinned mesh samples, create PC2 geometry caches and prepare an isolated Blender scene. The original input assets and local private scene data are required for a rebuild. The hold verification checks each vertex at every frame of the orbit and compares the two renderings at the same camera location. The action clip and automatic camera are also tested independently of Blender with `node --test tests/*.test.mjs`.
