"""backend/task_downloads_v3.py: «textures: separate» for the custom exports (owner 2026-11-18).

The custom export spec takes textures = "embedded" (default) | "separate" (FBX and .blend with a model). The worker
writes the same x-<hash>.<ext> file, without the media inside (its script names each texture by the sha1 of its
bytes); the download is then a ZIP packed here: the file + textures/<the same names> cut from the snapshot GLB the
worker read. The manifest's options say «textures»: ["embedded", "separate"].

    python3 patch_downloads_textures.py <task_downloads_v3.py>"""
import sys

p = sys.argv[1]
s = open(p, encoding="utf-8").read()
if "pack_separate" in s:
    print("already patched")
    sys.exit(0)


def rep(a, b):
    global s
    assert s.count(a) == 1, (a[:70], s.count(a))
    s = s.replace(a, b)


rep('''    mixamo = bool(body.get("mixamo", False)) and category in MIXAMO_CATEGORIES
''', '''    mixamo = bool(body.get("mixamo", False)) and category in MIXAMO_CATEGORIES
    textures = str(body.get("textures") or "embedded")           # owner 2026-11-18: inside the file or beside it
    if textures not in ("embedded", "separate"):
        raise _error(422, "download_unknown_format")
    if TARGETS[target] == "glb" or not mesh:                     # a GLB always carries them; no model, no textures
        textures = "embedded"
''')
rep('''            "mesh": mesh, "mixamo": mixamo, "version": version}
''', '''            "mesh": mesh, "mixamo": mixamo, "version": version, "textures": textures}
''')
rep('''    body = json.dumps({**{k: spec[k] for k in ("target", "clips", "mesh", "mixamo")}, "sha16": sha16},
''', '''    body = json.dumps({**{k: spec[k] for k in ("target", "clips", "mesh", "mixamo")}, "sha16": sha16,
                       **({"textures": "separate"} if spec.get("textures") == "separate" else {})},
''')
rep('''def split_clips(glb: Path, keep: list[str], dst: Path) -> None:
''', '''def texture_name(data: bytes) -> str:
    """The file name of a texture by its bytes: the same rule as v3_export_blender.texture_name."""
    ext = ("png" if data[:8] == bytes.fromhex("89504e470d0a1a0a") else "jpg" if data[:2] == bytes.fromhex("ffd8")
           else "webp" if data[:4] == b"RIFF" and data[8:12] == b"WEBP" else "bin")
    return f"tex_{hashlib.sha1(data).hexdigest()[:10]}.{ext}"


def glb_textures(glb: Path) -> dict[str, bytes]:
    """{texture_name: bytes} of every image embedded in a GLB."""
    out: dict[str, bytes] = {}
    with glb.open("rb") as fh:
        head = fh.read(20)
        if len(head) < 20 or head[:4] != b"glTF":
            return out
        length = struct.unpack_from("<I", head, 12)[0]
        doc = json.loads(fh.read(length).decode("utf-8"))
        base = 20 + length + 8
        for img in doc.get("images") or []:
            bv = (doc.get("bufferViews") or [])[img["bufferView"]] if isinstance(img.get("bufferView"), int) else None
            if not bv:
                continue
            fh.seek(base + int(bv.get("byteOffset") or 0))
            data = fh.read(int(bv["byteLength"]))
            out[texture_name(data)] = data
    return out


def pack_separate(model: Path, glb: Path, dst: Path, inner_name: str) -> None:
    """The ZIP of a «textures: separate» export: the file + textures/ beside it (owner 2026-11-18)."""
    tmp = dst.with_name(f".{dst.name}.{secrets.token_hex(4)}.tmp")
    try:
        with zipfile.ZipFile(tmp, "w") as zf:
            zf.write(model, inner_name, compress_type=zipfile.ZIP_DEFLATED)
            for name, data in sorted(glb_textures(glb).items()):
                zf.writestr(zipfile.ZipInfo(f"textures/{name}", time.localtime()[:6]), data,
                            compress_type=zipfile.ZIP_STORED)
            zf.writestr("README.txt", "Keep the «textures» folder next to the model file: the file refers to the "
                                      "textures by the relative path textures/<name>.")
        os.replace(tmp, dst)
    finally:
        if tmp.exists():
            tmp.unlink()


def split_clips(glb: Path, keep: list[str], dst: Path) -> None:
''')
rep('''                    "worker_spec": {"clips": rec["clips"], "mesh": rec["mesh"], "mixamo": rec["mixamo"],
                                    "format": rec["ext"], "preset": rec["target"]}}
''', '''                    "worker_spec": {"clips": rec["clips"], "mesh": rec["mesh"], "mixamo": rec["mixamo"],
                                    "format": rec["ext"], "preset": rec["target"],
                                    "textures": rec.get("textures") or "embedded"}}
''')
rep('''            name = "-".join(p for p in parts if p) + "." + custom.group(2)
''', '''            name = "-".join(p for p in parts if p) + "." + custom.group(2)
            if rec.get("textures") == "separate":                 # the file + its textures folder, one ZIP
                zpath = folder / f"{fmt}.zip"
                if not zpath.is_file():
                    await asyncio.to_thread(pack_separate, target, folder / "rigged.glb", zpath, name)
                target = zpath
                name = "-".join(p for p in parts if p) + "-textures.zip"
''')
rep('''                "mixamo": cat["category"] in MIXAMO_CATEGORIES,
            },
''', '''                "mixamo": cat["category"] in MIXAMO_CATEGORIES,
                "textures": ["embedded", "separate"],
            },
''')
for mod in ("hashlib", "zipfile", "secrets", "struct", "os", "time", "json"):
    assert ("import " + mod) in s, mod
compile(s, p, "exec")
open(p, "w", encoding="utf-8", newline="\n").write(s)
print("patched", p)
