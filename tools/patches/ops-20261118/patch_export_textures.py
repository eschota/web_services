"""backend/v3_export_blender.py: textures inside the file or beside it (owner 2026-11-18: «сделай чтобы можно было
экспортировать с эмбеддинг текстурами… Я хочу иметь возможность скачать как отдельно так и все вместе»).

spec.textures = "embedded" (default, as before: FBX with embedded media, .blend with packed images) or "separate":
the images are written to out_dir/textures/tex_<sha1 of the file's bytes, 10 hex>.<ext> and the FBX / .blend refer
to them by a relative path (textures/...). The backend packs the ZIP from the same bytes of the source GLB.

    python3 patch_export_textures.py <v3_export_blender.py>"""
import sys

p = sys.argv[1]
s = open(p, encoding="utf-8").read()
if "externalize_textures" in s:
    print("already patched")
    sys.exit(0)


def rep(a, b):
    global s
    assert s.count(a) == 1, (a[:70], s.count(a))
    s = s.replace(a, b)


rep('''Textures are embedded (path_mode COPY + embed_textures). Deform bones only; the «_End» leaves only point.
''', '''Textures are embedded (path_mode COPY + embed_textures) unless spec.textures is "separate": then the images are written
to out_dir/textures/tex_<sha1[:10]>.<ext> and the FBX / .blend refer to them by a relative path (the backend packs the
ZIP). Deform bones only; the «_End» leaves only point.
''')
rep('''import json
import os
''', '''import hashlib
import json
import os
''')
rep('''def export_fbx(path, *, all_actions, nla_strips=False):
''', '''def texture_name(data):
    """The file name of an image by its bytes - the backend names the same bytes the same way."""
    ext = ("png" if data[:8] == bytes.fromhex("89504e470d0a1a0a") else "jpg" if data[:2] == bytes.fromhex("ffd8")
           else "webp" if data[:4] == b"RIFF" and data[8:12] == b"WEBP" else "bin")
    return f"tex_{hashlib.sha1(data).hexdigest()[:10]}.{ext}"


def externalize_textures(out):
    """Every packed image -> out/textures/<texture_name>, the image now reads that file. -> the names written."""
    tdir = os.path.join(out, "textures")
    names = []
    for img in bpy.data.images:
        pf = img.packed_file
        if pf is None or not pf.size:
            continue
        data = bytes(pf.data)
        name = texture_name(data)
        os.makedirs(tdir, exist_ok=True)
        with open(os.path.join(tdir, name), "wb") as fh:
            fh.write(data)
        img.unpack(method="REMOVE")
        img.filepath = os.path.join(tdir, name)
        img.source = "FILE"
        img.name = name.rsplit(".", 1)[0]
        names.append(name)
    return sorted(set(names))


def export_fbx(path, *, all_actions, nla_strips=False, embed=True):
''')
rep('''        bake_anim_simplify_factor=0.0, path_mode="COPY", embed_textures=True,
''', '''        bake_anim_simplify_factor=0.0, path_mode="COPY" if embed else "RELATIVE", embed_textures=bool(embed),
''')
rep('''    path = os.path.join(out, f"out.{fmt}")
    whole = bool(shapes and actions)                     # a face rig: every clip with its expression weights
    if fmt == "fbx":
        if whole:
            rep["shape_strips"] = lay_nla(arm, actions, shapes, apart=True)
            export_fbx(path, all_actions=False, nla_strips=True)
        else:
            export_fbx(path, all_actions=len(actions) > 1)
''', '''    path = os.path.join(out, f"out.{fmt}")
    whole = bool(shapes and actions)                     # a face rig: every clip with its expression weights
    separate = str(spec.get("textures") or "embedded") == "separate" and fmt in ("fbx", "blend") and bool(meshes)
    if separate:                                         # owner 2026-11-18: the textures beside the file
        rep["textures"] = {"mode": "separate", "files": externalize_textures(out)}
    else:
        rep["textures"] = {"mode": "embedded"}
    if fmt == "fbx":
        if whole:
            rep["shape_strips"] = lay_nla(arm, actions, shapes, apart=True)
            export_fbx(path, all_actions=False, nla_strips=True, embed=not separate)
        else:
            export_fbx(path, all_actions=len(actions) > 1, embed=not separate)
''')
rep('''        bpy.ops.file.pack_all()
        bpy.ops.wm.save_as_mainfile(filepath=path, compress=True, copy=True)
''', '''        if not separate:
            bpy.ops.file.pack_all()
        bpy.ops.wm.save_as_mainfile(filepath=path, compress=True, copy=True, relative_remap=True)
''')
compile(s, p, "exec")
open(p, "w", encoding="utf-8", newline="\n").write(s)
print("patched", p)
