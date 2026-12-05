import test from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';

const source = await readFile(new URL('../../task.html', import.meta.url), 'utf8');

test('rail render targets convert physical pixels back to logical viewport units', () => {
    assert.match(source, /logicalRenderTargetViewportSize\(\s*renderTarget\.width,\s*renderTarget\.height,\s*renderer\.getPixelRatio\(\)/s);
    assert.match(source, /renderer\.setViewport\(0,\s*0,\s*logicalViewport\.width,\s*logicalViewport\.height\)/);
    assert.doesNotMatch(source, /renderer\.setViewport\(0,\s*0,\s*renderTarget\.width,\s*renderTarget\.height\)/);
});

test('animated preview is synchronously grounded and reframed after the mixer is ready', () => {
    const glbMixerIndex = source.indexOf('mixer = animations.length ? new THREE.AnimationMixer(model) : null;');
    const glbConfigureIndex = source.indexOf('configureAnimationPlaylistForCurrentModel();', glbMixerIndex);
    const glbFramingIndex = source.indexOf('stabilizeAnimationPreviewPose(`animated pose ${label}`', glbConfigureIndex);
    const stabilizationStart = source.indexOf("function stabilizeAnimationPreviewPose(reason = 'animation preview', options = {})");
    const stabilizationEnd = source.indexOf('function normalizeClipKey', stabilizationStart);
    const stabilizationSource = source.slice(stabilizationStart, stabilizationEnd);
    const loadModelStart = source.indexOf('async function loadModel(');
    const loadModelEnd = source.indexOf('// Load FBX model with animations', loadModelStart);
    assert.ok(glbMixerIndex >= 0);
    assert.ok(glbConfigureIndex > glbMixerIndex);
    assert.ok(glbFramingIndex > glbConfigureIndex);
    assert.match(stabilizationSource, /snapCurrentModelToGround\(\{[\s\S]*precise:\s*true/);
    assert.match(stabilizationSource, /animationPlaylistRootSnapshots\.set\(currentModel, captureRootTransform\(currentModel\)\)/);
    assert.match(stabilizationSource, /autorigViewerPreciseBoundsInfo\s*=\s*animatedBoundsInfo/);
    assert.match(stabilizationSource, /fitCameraToModelBounds\(currentModel, reason/);
    assert.match(stabilizationSource, /node\?\.isSkinnedMesh\) node\.frustumCulled = false/);
    assert.doesNotMatch(source.slice(loadModelStart, loadModelEnd), /requestAnimationFrame\(/);
    assert.match(source, /fitSplitAuxiliaryCameras\(currentModel,\s*cachedBoundsInfo\)/);
    assert.doesNotMatch(source, /fitCameraToModelBounds\(currentModel,\s*'split viewport layout'/);
    assert.match(source, /updateShadowCatcherPlaneForModel\(currentModel,\s*'perspective',\s*false,\s*groundedBox\)/);
});

test('external FBX locomotion keeps root X/Z in-place after bind-pose rebasing', () => {
    const helperStart = source.indexOf('function cloneRootPositionTrackRelativeToBind(');
    const helperEnd = source.indexOf('function customClipPositionScaleFactor', helperStart);
    const helperSource = source.slice(helperStart, helperEnd);
    assert.ok(helperStart >= 0 && helperEnd > helperStart);
    assert.match(helperSource, /next\.values\[index\] = baseX;/);
    assert.match(helperSource, /next\.values\[index \+ 2\] = baseZ;/);
    assert.match(helperSource, /next\.values\[index \+ 1\] = baseY \+ \(\(\(Number\(next\.values\[index \+ 1\]\)/);
    assert.doesNotMatch(helperSource, /sourceBaseX\) \* scaleFactor/);
    assert.doesNotMatch(helperSource, /sourceBaseZ\) \* scaleFactor/);
});

test('animation cache swaps restore grounded root and reuse precise framing bounds', () => {
    assert.match(source, /cacheKey === 'animations'[\s\S]*animationPlaylistRootSnapshots\.get\(currentModel\)[\s\S]*autorigViewerPreciseBoundsInfo/);
    assert.match(source, /restoreRootTransform\(currentModel,\s*groundedSnapshot\)/);
    assert.match(source, /cachedBoundsInfo\s*=\s*preciseBoundsInfo/);
});

test('mode controls are bottom-centered and animal-only restrictions stay visible', () => {
    assert.match(source, /id="viewer-rigtype-wrap" class="viewer-mode-dock" data-split-viewport-no-activate/);
    assert.match(source, /\.viewer-mode-dock\s*\{[\s\S]*bottom:\s*0\.75rem;[\s\S]*transform:\s*translateX\(-50%\);[\s\S]*z-index:\s*40;/);
    assert.match(source, /splitViewportControlAnchor\([\s\S]*modeDock\.style\.left[\s\S]*modeDock\.style\.bottom/);
    assert.match(source, /taskIsAnimalForPlayMode\(taskState\)[\s\S]*allowed:\s*false,\s*hidden:\s*false,/);
    assert.match(source, /button\.classList\.toggle\('is-disabled',\s*!allowed\)/);
    assert.match(source, /button\.removeAttribute\('disabled'\)/);
    assert.match(source, /\.animation-rail:not\(\.is-collapsed\)\s*\{\s*bottom:\s*3\.75rem;/);
    assert.match(source, /playModeBtn\?\.addEventListener\('click'/);
    assert.match(source, /ragdollModeBtn\?\.addEventListener\('click'/);
});

test('animation rail stays interactive on narrow screens and keeps accessibility state synchronized', () => {
    assert.doesNotMatch(source, /#model-viewer-wrap,\s*#custom-animations-wrap,\s*#blueprint-viewer-card/);
    assert.doesNotMatch(source, /#custom-animations-wrap,\s*#blueprint-viewer-card\s*\{\s*position:\s*static\s*!important/);
    assert.match(source, /\.animation-rail\s*\{[\s\S]*position:\s*absolute;[\s\S]*z-index:\s*35;/);
    assert.match(source, /const setAnimationRailCollapsed = \(collapsed\) => \{/);
    assert.match(source, /collapseBtn\.setAttribute\('aria-expanded',\s*String\(!collapsed\)\)/);
    assert.match(source, /aria-expanded="true"/);
    assert.match(source, /#custom-animations-wrap\.is-collapsed ~ #viewer-camera-wrap\s*\{[\s\S]*left:\s*calc\(0\.75rem \+ 38px \+ 0\.4rem\)/);
    assert.match(source, /@media \(max-width: 980px\)[\s\S]*#viewer-camera-wrap\s*\{[\s\S]*min\(170px,\s*calc\(100% - 1\.5rem\)\)/);
    assert.match(source, /#viewer-camera-wrap\s*\{[\s\S]*min\(180px, 26%\)[\s\S]*\+ 72px\)/);
});

test('fullscreen keeps the viewer overlay and controls in the fullscreen tree', () => {
    assert.match(source, /const targetElement = document\.getElementById\('model-viewer-container'\) \|\| host;/);
    assert.doesNotMatch(source, /const targetElement = host;/);
    assert.match(source, /#model-viewer-container:fullscreen,[\s\S]*height:\s*100vh\s*!important;/);
});

test('perspective uses its actual split rect and auxiliary views use projected axes', () => {
    assert.match(source, /const perspectiveRect = splitViewportController\?\.getRect\?\.\('perspective'\)/);
    assert.match(source, /viewerPerspectiveFitDistance\(\s*boundsInfo\.size,\s*aspect,\s*viewCamera\.fov,\s*viewId,\s*1\.9/s);
    assert.match(source, /viewerPerspectiveFitDistance\(size,\s*camera\.aspect,\s*nextFov,\s*'perspective',\s*padding\)/);
});
