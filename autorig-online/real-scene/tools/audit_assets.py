"""Verify Sura v2 source payloads, wardrobe slots and the Real Scene asset manifest."""
import argparse
import copy
from hashlib import sha256
import io
import json
import struct
from pathlib import Path
from zipfile import ZipFile

import numpy as np
from PIL import Image

from sura_prepare import ALTERNATES, MEMBER, OUT, PACK, ROOT


def digest(data):
    return sha256(data).hexdigest()


class Glb:
    def __init__(self, data):
        magic, version, length, size, kind = struct.unpack_from("<4sIII4s", data, 0)
        if (magic, version, length, kind) != (b"glTF", 2, len(data), b"JSON"):
            raise ValueError("Invalid GLB header")
        self.doc = json.loads(data[20:20 + size])
        length, kind = struct.unpack_from("<I4s", data, 20 + size)
        self.binary = memoryview(data)[28 + size:]
        if kind != b"BIN\x00" or length != len(self.binary):
            raise ValueError("Invalid GLB binary chunk")
        self.meshes = {mesh["name"]: mesh for mesh in self.doc["meshes"]}
        self.maps = {}
        for image in self.doc["images"]:
            data = self.view(image["bufferView"])
            with Image.open(io.BytesIO(data)) as img:
                dimensions = img.size
            record = (digest(data), dimensions, image["mimeType"])
            if image["name"] in self.maps:
                raise ValueError(f"Duplicate image in GLB: {image['name']}")
            self.maps[image["name"]] = record

    def view(self, idx):
        view = self.doc["bufferViews"][idx]
        start = view.get("byteOffset", 0)
        stop = start + view["byteLength"]
        if view["buffer"] != 0 or start < 0 or stop > len(self.binary):
            raise ValueError(f"Invalid bufferView {idx}")
        return self.binary[start:stop]

    def attribute(self, idx):
        info = dict(self.doc["accessors"][idx])
        view = info.pop("bufferView")
        return info, digest(self.view(view))

    def material(self, idx):
        info = copy.deepcopy(self.doc["materials"][idx])
        for group in (info, info.get("pbrMetallicRoughness", {})):
            for key, slot in group.items():
                if key.endswith("Texture"):
                    texture = self.doc["textures"][slot.pop("index")]
                    slot["image"] = self.doc["images"][texture["source"]]["name"]
                    slot["sampler"] = self.doc["samplers"][texture["sampler"]]
        return info

    def indices(self, prim):
        accessor = self.doc["accessors"][prim["indices"]]
        dtype = {5123:"<u2", 5125:"<u4"}[accessor["componentType"]]
        return np.frombuffer(self.view(accessor["bufferView"]), dtype=dtype,
                             count=accessor["count"], offset=accessor.get("byteOffset", 0)).reshape(-1, 3)


def validate_primitive(source, target, original, current, label, part=None):
    attrs = original["attributes"]
    assert set(attrs) == set(current["attributes"]), label
    assert original.get("mode", 4) == current.get("mode", 4), label
    assert source.material(original["material"]) == target.material(current["material"]), label
    checks = {}
    for semantic, index in attrs.items():
        expected = source.attribute(index)
        observed = target.attribute(current["attributes"][semantic])
        assert expected == observed, (label, semantic)
        checks[semantic] = observed[1]
    if part:
        position = source.doc["accessors"][attrs["POSITION"]]
        points = np.frombuffer(source.view(position["bufferView"]), dtype="<f4").reshape(-1, 3)
        triangles = source.indices(original)
        upper = points[triangles, 1] > 1.068
        assert (upper.all(axis=1) == upper.any(axis=1)).all(), label
        expected = triangles[upper[:, 0] == (part == "Top")]
        actual = target.indices(current)
        assert expected.dtype == actual.dtype and np.array_equal(expected, actual), (label, part)
        checks["indices"] = digest(actual.tobytes())
    else:
        expected = source.attribute(original["indices"])
        actual = target.attribute(current["indices"])
        assert expected == actual, (label, "indices")
        checks["indices"] = actual[1]
    return checks


def source_checks(source, target, swim):
    src_skin = source.doc["skins"][0]
    dst_skin = target.doc["skins"][0]
    assert src_skin["joints"] == dst_skin["joints"]
    for joint in src_skin["joints"]:
        assert source.doc["nodes"][joint] == target.doc["nodes"][joint], joint
    assert source.attribute(src_skin["inverseBindMatrices"]) == target.attribute(dst_skin["inverseBindMatrices"])
    result = {}
    for name, mesh in source.meshes.items():
        for i, prim in enumerate(mesh["primitives"]):
            dest = name
            offset = i
            if swim and name == "Body" and i > 0:
                dest, offset = "InsetBody", i - 1
            parts = ("Top", "Bottom") if name in ("Swimsuit", "Swimsuit_Cords") else (None,)
            for part in parts:
                output_name = f"{dest}_{part}" if part else dest
                label = f"{output_name}/{offset}"
                current = target.meshes[output_name]["primitives"][offset]
                result[label] = validate_primitive(source, target, prim, current, label, part)
    return result


def audit_sura():
    data = OUT.read_bytes()
    target = Glb(data)
    source_files, maps, geometry = {}, {}, {}
    with ZipFile(PACK) as archive:
        for member in (MEMBER, *ALTERNATES.values()):
            raw = archive.read(member)
            source_files[member] = digest(raw)
            source = Glb(raw)
            if member == MEMBER:
                assert target.binary[:len(source.binary)] == source.binary
                assert target.doc["skins"] == source.doc["skins"]
            for name, info in source.maps.items():
                assert target.maps.get(name) == info, (member, name, "map SHA, resolution or MIME mismatch")
                maps[name] = info
            checks = source_checks(source, target, member == ALTERNATES["swimsuit"])
            for label, attributes in checks.items():
                assert geometry.get(label, attributes) == attributes, label
                geometry[label] = attributes
    assert target.maps == maps and len(maps) == 30
    assert len(geometry) == sum(len(mesh["primitives"]) for mesh in target.doc["meshes"])
    rig = next(n for n in target.doc["nodes"] if n["name"] == "Sura_Armature")
    options = rig["extras"]["realScene"]["optionalChildren"]
    assert not set(options).intersection(rig["children"])
    slots = {}
    for i in options + rig["children"]:
        node = target.doc["nodes"][i]
        tag = node.get("extras", {}).get("realScene")
        if not tag:
            continue
        assert tag["active"] == (i in rig["children"])
        assert tag["active"] == (tag["variant"] in ("waves", "office"))
        slots.setdefault(tag["slot"], set()).add(tag["variant"])
    assert slots == {"top": {"office", "skirt", "swimsuit"}, "bottom": {"office", "skirt", "swimsuit"},
                     "hairStyle": {"waves", "pony", "bob"}}
    return {
        "owner": "SuraProject", "version": "v2", "source": PACK.relative_to(ROOT.parent).as_posix(),
        "exports": source_files, "bundleSha256": digest(data),
        "unchanged4kMaps": {k: v[0] for k, v in maps.items() if v[1] == (4096, 4096)},
        "unchanged2kMaps": {k: v[0] for k, v in maps.items() if v[1] == (2048, 2048)},
        "unchangedMaps": {k: v[0] for k, v in maps.items()},
        "meshPayloadSha256": geometry, "joints": len(target.doc["skins"][0]["joints"]),
        "slots": {k: sorted(v) for k, v in slots.items()}, "accessories": ["clips", "wrap", "cuff"],
        "optionalNodes": len(options),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check-only", action="store_true", help="Verify the bundle without writing the reuse manifest")
    args = parser.parse_args()
    sura = audit_sura()
    provenance = ROOT / "public/cathedral/provenance.json"
    cat = json.loads(provenance.read_text(encoding="utf-8"))
    report = {
        "name": "Real Scene", "version": 1, "sura": sura,
        "environment": {"owner": "RealVolumetric", "source": cat["source"],
                        "manifest": "public/cathedral/provenance.json",
                        "manifestSha256": digest(provenance.read_bytes())},
        "viewer": json.loads((ROOT / "src/autorig/sources.json").read_text(encoding="utf-8")),
        "assets": {p.relative_to(ROOT).as_posix(): digest(p.read_bytes())
                   for p in sorted((ROOT / "public").rglob("*")) if p.is_file()},
    }
    if not args.check_only:
        output = ROOT / "reuse-manifest.json"
        output.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"Verified {len(sura['unchangedMaps'])} original maps "
          f"({len(sura['unchanged4kMaps'])} at 4K, {len(sura['unchanged2kMaps'])} at 2K), "
          f"{len(sura['meshPayloadSha256'])} mesh primitives, {sura['joints']} joints, "
          f"{sura['optionalNodes']} alternate nodes and {len(report['assets'])} public assets.")
    print(OUT.stat().st_size, sura["bundleSha256"])


if __name__ == "__main__":
    main()
