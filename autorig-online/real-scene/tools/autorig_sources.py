"""Package the studio's offline AutoRig motion library and pin the viewer modules it uses."""
import hashlib
import json
from pathlib import Path
import struct
from zipfile import ZipFile


ROOT = Path(__file__).resolve().parents[1]
VIEWER = Path("R:/autorig/autorig-online/static/js")
ARCHIVE = ROOT.parent / "ASStore26/SuraProject/product/cgtrader_v1/dist_v2/Sura_AutoRig_Animated_Pack_v2.zip"
RUNTIME = ROOT / "src/autorig"
MEDIA = ROOT / "public/autorig"


def digest(data):
    return hashlib.sha256(data).hexdigest()


def read_glb(data):
    magic, version, total, length, kind = struct.unpack_from("<4sIIII", data)
    assert magic == b"glTF" and version == 2 and total == len(data) and kind == 0x4E4F534A
    document = json.loads(data[20 : 20 + length])
    binary_length, binary_kind = struct.unpack_from("<II", data, 20 + length)
    assert binary_kind == 0x004E4942
    return document, memoryview(data)[28 + length : 28 + length + binary_length]


def animation_glb(data):
    source, binary = read_glb(data)
    skin = source["skins"][0]
    joints = set(skin["joints"])
    joints.add(skin["skeleton"])
    parents = {child: i for i, node in enumerate(source["nodes"]) for child in node.get("children", [])}
    for index in list(joints):
        while index in parents:
            index = parents[index]
            joints.add(index)
    node_map = {old: new for new, old in enumerate(sorted(joints))}
    nodes = []
    for index in sorted(joints):
        raw = source["nodes"][index]
        node = {k: raw[k] for k in ("name", "translation", "rotation", "scale", "matrix") if k in raw}
        children = [node_map[c] for c in raw.get("children", []) if c in node_map]
        if children:
            node["children"] = children
        nodes.append(node)

    views = []
    accessors = []
    accessor_map = {}
    blob = bytearray()

    def transfer(old):
        if old in accessor_map:
            return accessor_map[old]
        accessor = dict(source["accessors"][old])
        view = dict(source["bufferViews"][accessor["bufferView"]])
        offset = view.get("byteOffset", 0)
        view["byteOffset"] = len(blob)
        blob.extend(binary[offset : offset + view["byteLength"]])
        blob.extend(bytes(-len(blob) % 4))
        accessor["bufferView"] = len(views)
        views.append(view)
        accessor_map[old] = len(accessors)
        accessors.append(accessor)
        return accessor_map[old]

    for clip in source["animations"]:
        for channel in clip["channels"]:
            target = channel["target"]
            target["node"] = node_map[target["node"]]
        for sampler in clip["samplers"]:
            sampler["input"] = transfer(sampler["input"])
            sampler["output"] = transfer(sampler["output"])
    result = {
        "asset": {"version": "2.0", "generator": "Real Scene / AutoRig motion subset"},
        "scene": 0,
        "scenes": [{"nodes": [node_map[k] for k in sorted(joints) if k not in parents]}],
        "nodes": nodes,
        "skins": [{"skeleton": node_map[skin["skeleton"]], "joints": [node_map[i] for i in skin["joints"]]}],
        "animations": source["animations"],
        "accessors": accessors,
        "buffers": [{"byteLength": len(blob)}],
        "bufferViews": views,
    }
    header = json.dumps(result, separators=(",", ":")).encode()
    header += b" " * (-len(header) % 4)
    return (
        struct.pack("<4sIIII", b"glTF", 2, 28 + len(header) + len(blob), len(header), 0x4E4F534A)
        + header + struct.pack("<II", len(blob), 0x004E4942) + blob
    )


def main():
    RUNTIME.mkdir(parents=True, exist_ok=True)
    MEDIA.mkdir(parents=True, exist_ok=True)
    provenance = {}
    for module in ("task-viewer-animation-optimizer.js", "viewer-v3-contract.js"):
        content = (VIEWER / module).read_bytes()
        (RUNTIME / module).write_bytes(content)
        provenance[module] = {"source": f"autorig-online/static/js/{module}", "sha256": digest(content)}
    with ZipFile(ARCHIVE) as package:
        path = next(p for p in package.namelist() if p.endswith(".glb"))
        content = package.read(path)
    packed = animation_glb(content)
    (MEDIA / "motions.glb").write_bytes(packed)
    document, _ = read_glb(packed)
    provenance["motions.glb"] = {
        "source": str(ARCHIVE.relative_to(ROOT.parent)).replace("\\", "/") + "/" + path,
        "originalSha256": digest(content),
        "sha256": digest(packed),
        "clips": [clip["name"] for clip in document["animations"]],
        "transformation": "Keep animation channels and joint hierarchy only. Reindex referenced buffers.",
    }
    (RUNTIME / "sources.json").write_text(json.dumps(provenance, indent=2) + "\n", encoding="utf-8")
    print(f"{len(document['nodes'])} motion nodes, {len(document['animations'])} clips, {len(packed)} bytes")


if __name__ == "__main__":
    main()
