"""Convert the owner's Real Volumetric Unity cathedral to static Three.js draw batches.

Requires NumPy, Pillow, scipy, UnityPy and OpenEXR. Run with Python from the project.
Positions, triangle winding, UV tiling and renderer lightmap scale-offsets are resolved
at build time. No Unity or network dependency is required in the browser.
"""
from collections import defaultdict
from hashlib import sha256
import json
from pathlib import Path
import re
import sys

import numpy as np
from PIL import Image
from scipy.spatial.transform import Rotation

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / ".work/cathedral/deps"))
import OpenEXR
import UnityPy

SAMPLES = ROOT.parent / "ASStore26/RealVolumetric/project/Assets/RealVolumetric/Samples"
CAT = SAMPLES / "Cathedral"
OUTPUT = ROOT / "public/cathedral"
ORIGIN = np.array([0, .9, 28.58])
HASHES = {}


def track(path):
    key = path.relative_to(SAMPLES).as_posix()
    HASHES[key] = sha256(path.read_bytes()).hexdigest()
    return path


def read(path):
    return track(path).read_text(encoding="utf-8-sig")


def guid_paths(folder, pattern):
    return {re.search(r"^guid: (\w+)", p.read_text(), re.M)[1]: p.with_suffix("")
            for p in folder.rglob(pattern + ".meta")}


def vector(text):
    return [float(v) for v in re.findall(r"[a-z]: ([-+0-9.eE]+)", text)]


def mesh_arrays(path):
    text = read(path)
    count = int(re.search(r"m_VertexCount: (\d+)", text)[1])
    data = bytes.fromhex(re.search(r"_typelessdata: (\w+)", text)[1])
    vertices = np.frombuffer(data, "<f4").reshape(count, -1)
    assert vertices.shape[1] in (12, 14), path
    assert re.search(r"m_IndexFormat: (\d+)", text)[1] == "0", path
    indices = bytes.fromhex(re.search(r"m_IndexBuffer: (\w+)", text)[1])
    triangles = np.frombuffer(indices, "<u2").reshape(-1, 3)
    return vertices, triangles


def prefab_parts(path):
    docs = re.split(r"--- !u!\d+ &(\d+)\n", read(path))[1:]
    filters = {}
    renderers = []
    for key, data in zip(docs[::2], docs[1::2]):
        if not data.startswith(("MeshRenderer:", "MeshFilter:")):
            continue
        owner = re.search(r"m_GameObject: \{fileID: (\d+)", data)[1]
        if data.startswith("MeshFilter:"):
            filters[owner] = re.search(r"m_Mesh: .*guid: (\w+),", data)[1]
        else:
            mat = re.search(r"m_Materials:\s*- \{fileID: \d+, guid: (\w+),", data)[1]
            renderers.append((owner, int(key), mat))
    return [(filters[owner], key, mat) for owner, key, mat in renderers]


def materials_and_maps():
    texture_files = guid_paths(SAMPLES / "Textures", "*.png")
    material_files = guid_paths(SAMPLES / "Materials", "Cathedral*.mat")
    materials = {}
    processed = set()
    for guid, path in material_files.items():
        if path.stem == "Cathedral_Sky":
            continue
        txt = read(path)
        name = path.stem.removeprefix("Cathedral_")
        material = {
            "name": name,
            "color": vector(re.search(r"_BaseColor: (.*)", txt)[1])[:3],
            "metallic": float(re.search(r"_Metallic: (.*)", txt)[1]),
            "smoothness": float(re.search(r"_Smoothness: (.*)", txt)[1]),
            "tiling": [1, 1],
        }
        for tex_key, output_key in (("_BaseMap", "albedo"), ("_BumpMap", "normal"), ("_MetallicGlossMap", "mask")):
            found = re.search(tex_key + r":\s+m_Texture: .*?guid: (\w+),.*?\n\s+m_Scale: (.*)", txt)
            if not found:
                continue
            source = texture_files[found[1]]
            out = source.stem + ".webp"
            material[output_key] = out
            if output_key == "albedo":
                material["tiling"] = vector(found[2])
            if source in processed:
                continue
            processed.add(source)
            im = Image.open(track(source))
            if output_key == "mask":
                # Unity smoothness is alpha, metallic red. Three consumes G roughness, B metalness.
                pixels = np.asarray(im.convert("RGBA"))
                packing = np.empty((*pixels.shape[:2], 3), dtype=np.uint8)
                packing[:, :, 0] = pixels[:, :, 1]
                packing[:, :, 1] = 255 - np.rint(pixels[:, :, 3] * material["smoothness"]).astype(np.uint8)
                packing[:, :, 2] = pixels[:, :, 0]
                im = Image.fromarray(packing)
            im.save(OUTPUT / out, quality=92 if output_key == "albedo" else 96, method=4)
        materials[guid] = material
    return materials


def baked_lighting():
    env = UnityPy.load(str(track(CAT / "Cathedral/LightingData.asset")))
    data = next(obj for obj in env.objects if obj.type.name == "LightingDataAsset").read_typetree()
    bindings = {(key["targetPrefab"], key["targetObject"]): record
                for key, record in zip(data["m_LightmappedRendererDataIDs"], data["m_LightmappedRendererData"])}
    exr = OpenEXR.File(str(track(CAT / "Cathedral/Lightmap-0_comp_light.exr")))
    rgb = exr.channels()["RGBA"].pixels[:, :, :3]
    peak = float(np.max(rgb))
    linear = np.clip(rgb / peak, 0, 1)
    display = np.where(linear < .0031308, linear * 12.92, 1.055 * linear ** (1/2.4) - .055)
    Image.fromarray(np.rint(display * 255).astype(np.uint8)).save(OUTPUT / "Cathedral_Indirect.png")
    return bindings, peak


def instances():
    scene = read(CAT / "Cathedral.unity")
    for doc in scene.split("--- !u!1001 &")[1:]:
        key = int(doc.splitlines()[0])
        fields = dict(re.findall(r"propertyPath: (.*?)\n      value: (.*)", doc))
        guid = re.search(r"m_SourcePrefab: .*guid: (\w+),", doc)[1]
        position = np.array([float(fields["m_LocalPosition." + v]) for v in "xyz"])
        quaternion = [float(fields["m_LocalRotation." + v]) for v in "xyzw"]
        yield key, guid, fields["m_Name"], position, Rotation.from_quat(quaternion).as_matrix()


def export():
    OUTPUT.mkdir(parents=True, exist_ok=True)
    materials = materials_and_maps()
    meshes = {k: mesh_arrays(v) for k, v in guid_paths(SAMPLES / "Meshes", "Cathedral*.asset").items()}
    prefabs = {k: prefab_parts(v) for k, v in guid_paths(SAMPLES / "Prefabs/Cathedral", "*.prefab").items()}
    lighting, peak = baked_lighting()
    batches = defaultdict(list)
    counts = {"instances": 0, "renderers": 0, "bakedRenderers": 0, "vertices": 0, "triangles": 0}
    for instance, prefab_guid, name, position, rotation in instances():
        counts["instances"] += 1
        for mesh_guid, renderer, material_guid in prefabs[prefab_guid]:
            vertices, indices = meshes[mesh_guid]
            mat = materials[material_guid]
            record = lighting[(instance, renderer)]
            baked = record["lightmapIndex"] == 0
            transform = record["lightmapST"]
            xyz = (vertices[:, :3] @ rotation.T + position - ORIGIN) * [1, 1, -1]
            normals = (vertices[:, 3:6] @ rotation.T) * [1, 1, -1]
            uv = vertices[:, 10:12] * mat["tiling"]
            uv1 = np.zeros_like(uv)
            if baked:
                assert vertices.shape[1] == 14
                uv1 = vertices[:, 12:14] * [transform["x"], transform["y"]] + [transform["z"], transform["w"]]
                assert uv1.min() > -.01 and uv1.max() < 1.01
            triangles = indices[:, ::-1]
            if name.startswith(("WallBay", "EndWall", "Vault", "Arcade", "AisleCeiling", "Tracery", "Apse")):
                role = "Architecture"
            elif name.startswith(("Candle", "Chandelier", "Altar_Cross")):
                role = "Ornament"
            elif name.startswith(("Pier", "Pew")):
                role = "Nave"
            else:
                role = "Sanctuary"
            sector = round((ORIGIN[2] - position[2]) / 18)
            key = (mat["name"], baked, role, sector)
            batches[key].append((xyz, normals, uv, uv1, triangles))
            counts["renderers"] += 1
            counts["bakedRenderers"] += int(baked)
            counts["vertices"] += len(vertices)
            counts["triangles"] += len(indices)
    descriptors = []
    with (OUTPUT / "Cathedral.bin").open("wb") as stream:
        for (mat, baked, role, sector), items in sorted(batches.items()):
            coords, normals, tex, lm, indices = zip(*items)
            n = sum(len(x) for x in coords)
            length = sum(x.size for x in indices)
            batch = {"material": mat, "baked": baked, "role": role, "sector": sector, "vertices": n, "indices": length}
            offsets = np.cumsum([0] + [len(x) for x in coords[:-1]])
            topology = np.concatenate([tri.astype(np.uint32) + int(offset) for tri, offset in zip(indices, offsets)])
            assert topology.max() < n
            kind = "<u2" if n < 65536 else "<u4"
            vertex_data = (("position", np.concatenate(coords).astype("<f4")),
                           ("normal", np.rint(np.concatenate(normals) * 32767).astype("<i2")),
                           ("uv", np.concatenate(tex).astype("<f4")),
                           ("uv1", np.rint(np.clip(np.concatenate(lm), 0, 1) * 65535).astype("<u2")),
                           ("index", topology.astype(kind)))
            for label, data in vertex_data:
                stream.write(bytes((-stream.tell()) % 4))
                batch[label] = stream.tell()
                stream.write(data.tobytes())
            descriptors.append(batch)
    manifest = {"format": 1, "source": "RealVolumetric/Samples/Cathedral/Cathedral.unity",
                "unityOrigin": ORIGIN.tolist(), "lightmapPeak": peak, "counts": counts,
                "materials": list(materials.values()), "meshes": descriptors}
    (OUTPUT / "Cathedral.json").write_text(json.dumps(manifest, separators=(",", ":")), encoding="utf-8")
    (OUTPUT / "provenance.json").write_text(json.dumps({"source": str(SAMPLES.relative_to(ROOT.parent)),
            "files": HASHES, "stats": counts}, indent=2), encoding="utf-8")
    print(f"{len(descriptors)} draw batches, {len(meshes)} source meshes, {len(prefabs)} prefabs, {counts}")


if __name__ == "__main__":
    export()
