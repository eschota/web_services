/**
 * Reusable Site Footer Component
 * SEO-optimized footer with internal links (legacy fallback of the server partial)
 */

const TELEGRAM_ICON_SVG = `<svg viewBox="0 0 24 24" width="20" height="20" fill="currentColor" aria-hidden="true">
    <path d="M11.944 0A12 12 0 0 0 0 12a12 12 0 0 0 12 12 12 12 0 0 0 12-12A12 12 0 0 0 12 0a12 12 0 0 0-.056 0zm4.962 7.224c.1-.002.321.023.465.14a.506.506 0 0 1 .171.325c.016.093.036.306.02.472-.18 1.898-.962 6.502-1.36 8.627-.168.9-.499 1.201-.82 1.23-.696.065-1.225-.46-1.9-.902-1.056-.693-1.653-1.124-2.678-1.8-1.185-.78-.417-1.21.258-1.91.177-.184 3.247-2.977 3.307-3.23.007-.032.014-.15-.056-.212s-.174-.041-.249-.024c-.106.024-1.793 1.14-5.061 3.345-.48.33-.913.49-1.302.48-.428-.008-1.252-.241-1.865-.44-.752-.245-1.349-.374-1.297-.789.027-.216.325-.437.893-.663 3.498-1.524 5.83-2.529 6.998-3.014 3.332-1.386 4.025-1.627 4.476-1.635z"/>
</svg>`;

/**
 * Render the site footer
 * @returns {string} HTML string
 */
function renderSiteFooter() {
    // Legacy fallback: the same markup as the server partial static/partials/site-footer.html (the server renders
    // the footer in the initial HTML; this copy only runs when a page was not server-rendered). Every text
    // carries its data-i18n key, so I18n translates it like the partial.
    return `
    <footer class="site-footer">
        <div class="container">
            <div class="footer-grid">
                <div class="footer-brand">
                    <a href="/" class="footer-logo" aria-label="AutoRig.online home" data-i18n-aria-label="chrome_logo_aria">
                        <img src="/static/images/logo/autorig-logo.png" alt="AutoRig Online" height="120">
                    </a>
                    <p class="footer-tagline" data-i18n="footer_tagline">Upload any 3D model, a picture or a car picture: rigged and animated in about a minute, ready for Unity, Unreal and Blender.</p>
                </div>

                <div class="footer-links">
                    <h4 class="footer-heading" data-i18n="footer_services">Services</h4>
                    <ul>
                        <li><a href="/glb-auto-rig" data-i18n="footer_glb_rig">GLB Auto Rigging</a></li>
                        <li><a href="/fbx-auto-rig" data-i18n="footer_fbx_rig">FBX Auto Rigging</a></li>
                        <li><a href="/obj-auto-rig" data-i18n="footer_obj_rig">OBJ Auto Rigging</a></li>
                        <li><a href="/animal-rig" data-i18n="footer_animal_rig">Animal Rigging</a></li>
                        <li><a href="/image-to-rigged-3d-character" data-i18n="footer_image_to_rig">Image to Rigged Character</a></li>
                        <li><a href="/blender-plugin" data-i18n="footer_blender_plugin">Blender Plugin</a></li>
                        <li><a href="/how-it-works" data-i18n="footer_how_it_works">How It Works</a></li>
                        <li><a href="/faq" data-i18n="footer_faq">FAQ</a></li>
                        <li><a href="/guides" data-i18n="nav_guides">Guides</a></li>
                        <li><a href="/developers" data-i18n="chrome_footer_dev_api">Developer API</a></li>
                    </ul>
                </div>

                <div class="footer-links">
                    <h4 class="footer-heading" data-i18n="footer_guides">Guides</h4>
                    <ul>
                        <li><a href="/mixamo-alternative" data-i18n="footer_mixamo_alt">Mixamo Alternative</a></li>
                        <li><a href="/rig-glb-unity" data-i18n="footer_glb_unity">GLB for Unity</a></li>
                        <li><a href="/rig-fbx-unreal" data-i18n="footer_fbx_unreal">FBX for Unreal</a></li>
                        <li><a href="/glb-vs-fbx" data-i18n="footer_glb_vs_fbx">GLB vs FBX</a></li>
                        <li><a href="/t-pose-rig" data-i18n="chrome_footer_any_pose">Rigging in any pose</a></li>
                        <li><a href="/t-pose-vs-a-pose" data-i18n="footer_tpose">T-Pose vs A-Pose</a></li>
                        <li><a href="/animation-retargeting" data-i18n="footer_retargeting">Animation Retargeting</a></li>
                        <li><a href="/face-rig-animation" data-i18n="footer_face_rig">Face Rig &amp; Animation</a></li>
                        <li><a href="/auto-rig-obj" data-i18n="chrome_footer_obj_guide">OBJ rigging guide</a></li>
                    </ul>
                </div>

                <div class="footer-links">
                    <h4 class="footer-heading" data-i18n="footer_company">Company</h4>
                    <ul>
                        <li><a href="/gallery" data-i18n="nav_gallery">Gallery</a></li>
                        <li><a href="/buy-credits" data-i18n="chrome_footer_buy">Buy credits</a></li>
                    </ul>
                </div>
            </div>

            <div class="footer-bottom">
                <div class="footer-bottom-left">
                    <p class="footer-copyright" data-i18n="footer_copyright">&copy; 2026 AutoRig Online. All rights reserved.</p>
                    <nav class="footer-legal" aria-label="Legal" data-i18n-aria-label="chrome_legal">
                        <a href="/terms" data-i18n="footer_terms">Terms of Use</a>
                        <span class="footer-legal-sep" aria-hidden="true">·</span>
                        <a href="/user-agreement" data-i18n="footer_user_agreement">User Agreement</a>
                    </nav>
                </div>
                <div class="footer-social" style="flex-wrap:wrap; justify-content:center;">
                    <a href="https://www.producthunt.com/products/autorig-online?embed=true&amp;utm_source=embed&amp;utm_medium=post_embed" target="_blank" rel="noopener noreferrer" title="AutoRig.online on Product Hunt" data-i18n-title="chrome_ph_title" style="display:flex; align-items:center; gap:0.65rem; padding:0.45rem 0.7rem; background:#fff; color:#1a1a1a; border:1px solid rgba(255,255,255,0.2); border-radius:8px; text-decoration:none; box-shadow:0 8px 24px rgba(0,0,0,0.22);">
                        <img alt="AutoRig.online" src="https://ph-files.imgix.net/8a6be386-0972-4915-8161-07aa93ad6d03.png?auto=format&amp;fit=crop&amp;w=80&amp;h=80" width="32" height="32" loading="lazy" style="width:32px; height:32px; border-radius:6px; object-fit:cover; flex-shrink:0;">
                        <span style="display:flex; flex-direction:column; gap:0.05rem; line-height:1.15;">
                            <span style="font-size:0.78rem; font-weight:700; color:#1a1a1a;">AutoRig.online on Product Hunt</span>
                            <span style="font-size:0.72rem; font-weight:600; color:#ff6154;" data-i18n="chrome_ph_cta">Check it out →</span>
                        </span>
                    </a>
                    <a href="https://t.me/autorigonline" target="_blank" rel="noopener noreferrer" class="footer-social-link" title="Telegram">
                        ${TELEGRAM_ICON_SVG}
                        <span>Telegram</span>
                    </a>
                </div>
            </div>
        </div>
    </footer>
    `;
}

// Export for global use
window.SiteFooter = {
    render: renderSiteFooter
};
