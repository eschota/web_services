"""Combine Sura v2's three exports onto one armature and share their PBR maps."""

import copy
import hashlib
import json
import struct
from pathlib import Path
from zipfile import ZipFile

import numpy as np


ROOT = Path(__file__).resolve().parents[1]
PACK = ROOT.parent / "ASStore26/SuraProject/product/cgtrader_v1/dist_v2/Sura_Rigged_FBX_And_GLB_Pack_v2.zip"
MEMBER = "Exports_GLB/Sura_OfficeSet_StyleC_Rigged.glb"
ALTERNATES = {
    "skirt": "Exports_GLB/Sura_PleatedSkirtSet_StyleB_Rigged.glb",
    "swimsuit": "Exports_GLB/Sura_Swimsuit_StyleA_Rigged.glb",
}
OUT = ROOT / "public/sura/sura.glb"


def read_source(original):
    json_length = struct.unpack_from("<I", original, 12)[0]
    doc = json.loads(original[20:20 + json_length])
    start = 28 + json_length
    return doc, start


def append_buffer(doc, binary, description, data):
    view = dict(description, buffer=0, byteOffset=len(binary), byteLength=len(data))
    index = len(doc["bufferViews"])
    doc["bufferViews"].append(view)
    binary.extend(data)
    binary.extend(bytes(-len(binary) % 4))
    return index


def add_style(root, binary, original, outfit):
    doc, start = read_source(original)
    if doc["skins"][0]["joints"] != root["skins"][0]["joints"]:
        raise ValueError("Variant skeleton is incompatible")
    hair = "waves" if outfit == "swimsuit" else "pony"

    def view_bytes(index):
        view = doc["bufferViews"][index]
        offset = start + view.get("byteOffset", 0)
        return original[offset:offset + view["byteLength"]]

    def accessor(index):
        attr = dict(doc["accessors"][index])
        view = doc["bufferViews"][attr["bufferView"]]
        data = view_bytes(attr["bufferView"])
        attr["bufferView"] = append_buffer(root, binary, view, data)
        root["accessors"].append(attr)
        return len(root["accessors"]) - 1

    def texture(index):
        tex = dict(doc["textures"][index])
        image = dict(doc["images"][tex["source"]])
        view = doc["bufferViews"][image["bufferView"]]
        data = view_bytes(image["bufferView"])
        image["bufferView"] = append_buffer(root, binary, view, data)
        root["images"].append(image)
        tex["source"] = len(root["images"]) - 1
        root["textures"].append(tex)
        return len(root["textures"]) - 1

    def material(index):
        original_mat = doc["materials"][index]
        for i, existing in enumerate(root["materials"]):
            if existing["name"] == original_mat["name"]:
                return i
        mat = copy.deepcopy(original_mat)
        maps = {}
        for group in (mat, mat.get("pbrMetallicRoughness", {})):
            for slot, reference in group.items():
                if not slot.endswith("Texture"):
                    continue
                old = reference["index"]
                if old not in maps:
                    maps[old] = texture(old)
                reference["index"] = maps[old]
        root["materials"].append(mat)
        return len(root["materials"]) - 1

    armature = next(n for n in root["nodes"] if n["name"] == "Sura_Armature")
    for source in doc["nodes"]:
        if "mesh" not in source:
            continue
        slot = source["mesh"]
        if slot < 4 and not (slot == 0 and outfit == "swimsuit"):
            continue
        node = copy.deepcopy(source)
        mesh = copy.deepcopy(doc["meshes"][slot])
        if slot == 0:
            # The swim model has its own inset under the thin fabric.
            mesh["primitives"] = mesh["primitives"][1:]
            node["name"] = mesh["name"] = "InsetBody"
        if slot in (4, 5):
            node["extras"] = {"suraHair": hair}
        elif slot == 0:
            node["extras"] = {"suraInset": True}
        elif outfit == "skirt":
            node["extras"] = {"suraOutfit": outfit, "suraSlot": "top" if mesh["name"] == "TankTop" else "bottom"}
        for prim in mesh["primitives"]:
            prim["material"] = material(prim["material"])
            if slot not in (6, 7) or outfit != "swimsuit":
                prim["indices"] = accessor(prim["indices"])
            prim["attributes"] = {k: accessor(i) for k, i in prim["attributes"].items()}
        if slot in (6, 7) and outfit == "swimsuit":
            # Both the fabric and ties consist of two disconnected groups.
            # Preserve the weighted attributes once, split only their triangle indices.
            original_prim = doc["meshes"][slot]["primitives"][0]
            positions = doc["accessors"][original_prim["attributes"]["POSITION"]]
            vertices = np.frombuffer(view_bytes(positions["bufferView"]), dtype=np.float32).reshape(-1, 3)
            indices = doc["accessors"][original_prim["indices"]]
            dtype = {5123: np.uint16, 5125: np.uint32}[indices["componentType"]]
            triangles = np.frombuffer(view_bytes(indices["bufferView"]), dtype=dtype).reshape(-1, 3)
            upper = vertices[triangles, 1] > 1.068
            assert np.array_equal(upper.any(axis=1), upper.all(axis=1))
            for part, keep in (("top", upper[:, 0]), ("bottom", ~upper[:, 0])):
                index = dict(indices)
                faces = triangles[keep].ravel()
                index.update(count=len(faces), min=[int(faces.min())], max=[int(faces.max())])
                index["bufferView"] = append_buffer(root, binary, {"target": 34963}, faces.tobytes())
                part_mesh = copy.deepcopy(mesh)
                part_mesh["primitives"][0]["indices"] = len(root["accessors"])
                root["accessors"].append(index)
                part_name = node["name"] + "_" + part.title()
                part_mesh["name"] = part_name
                part_node = dict(node, name=part_name, mesh=len(root["meshes"]),
                                 extras={"suraOutfit": outfit, "suraSlot": part})
                root["meshes"].append(part_mesh)
                armature["children"].append(len(root["nodes"]))
                root["nodes"].append(part_node)
            continue
        node["mesh"] = len(root["meshes"])
        root["meshes"].append(mesh)
        armature["children"].append(len(root["nodes"]))
        root["nodes"].append(node)


def main():
    with ZipFile(PACK) as archive:
        original = archive.read(MEMBER)
    doc, start = read_source(original)
    # Keep the complete original office BIN chunk, including all skin, clothing,
    # rig and PBR payloads. The alternate assets are appended after its padding.
    result = bytearray(original[start:])
    for node in doc["nodes"]:
        if node.get("mesh") in (4, 5):
            node["extras"] = {"suraHair": "bob"}
        if node.get("mesh") in (6, 7):
            node["extras"] = {"suraOutfit": "office", "suraSlot": "top" if node["mesh"] == 6 else "bottom"}
    with ZipFile(PACK) as archive:
        for outfit, member in ALTERNATES.items():
            extra = archive.read(member)
            add_style(doc, result, extra, outfit)
            print("Source", member, hashlib.sha256(extra).hexdigest())

    # A standard viewer opens the dressed default only. Alternate nodes keep their
    # original skin, materials and accessors in the same GLB. Real Scene restores
    # those child references before glTF builds its skinned hierarchy.
    rig = next(n for n in doc["nodes"] if n["name"] == "Sura_Armature")
    kept, optional = [], []
    for i in rig["children"]:
        node = doc["nodes"][i]
        tags = node.get("extras", {})
        slot = tags.get("suraSlot") or ("hairStyle" if "suraHair" in tags else None)
        item = tags.get("suraOutfit") or tags.get("suraHair")
        selected = item in ("waves", "office")
        if slot:
            tags["realScene"] = {"slot": slot, "variant": item, "active": selected}
        (optional if tags.get("suraInset") or (slot and not selected) else kept).append(i)
    rig["children"] = kept
    rig.setdefault("extras", {})["realScene"] = {
        "profile": "sura.v2", "optionalChildren": optional, "version": 1
    }
    doc["scenes"][0]["name"] = "Sura"
    doc["buffers"][0]["byteLength"] = len(result)
    payload = json.dumps(doc, separators=(",", ":")).encode("utf-8")
    payload += b" " * (-len(payload) % 4)
    header = struct.pack("<4sIII4s", b"glTF", 2, 28 + len(payload) + len(result), len(payload), b"JSON")
    body = struct.pack("<I4s", len(result), b"BIN\x00")
    OUT.parent.mkdir(parents=True, exist_ok=True)
    output = header + payload + body + result
    temp = OUT.with_suffix(".writing.glb")
    temp.write_bytes(output)
    temp.replace(OUT)
    print("Source", MEMBER, hashlib.sha256(original).hexdigest())
    print("Result", len(output), hashlib.sha256(output).hexdigest())


if __name__ == "__main__":
    main()
