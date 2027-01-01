"""Convert the project's baked Unity cubemap to a linear equirectangular half-float texture."""

import hashlib
import sys
from pathlib import Path

import numpy as np


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools/lighting-qa/deps"))
import OpenEXR


def convert(source, destination):
    strip = OpenEXR.File(str(source)).channels()["RGB"].pixels.astype(np.float32)
    size = strip.shape[0]
    if strip.shape != (size, 6 * size, 3):
        raise ValueError(f"Expected Unity's horizontal cube strip, got {strip.shape}")
    width = 4 * size
    height = 2 * size
    phi = (np.arange(width) + .5) / width * np.pi * 2 - np.pi
    latitude = (np.arange(height) + .5) / height * np.pi - np.pi / 2
    u, v = np.meshgrid(phi, latitude)
    # Real Scene mirrors the Unity scene's depth axis.
    x, y, z = np.cos(u) * np.cos(v), np.sin(v), -np.sin(u) * np.cos(v)
    dominant = np.abs([x, y, z]).argmax(axis=0)
    image = np.ones((height, width, 4), dtype="<f2")
    for face, (signed_axis, horizontal, vertical) in enumerate((
        (x, -z, -y), (-x, z, -y), (y, x, z), (-y, x, -z), (z, x, -y), (-z, -x, -y),
    )):
        mask = (dominant == face // 2) & (signed_axis > 0)
        def uv(channel):
            return np.clip((channel[mask] / signed_axis[mask] + 1) * .5 * size - .5, 0., size - 1)
        horizontal_uv, vertical_uv = uv(horizontal), uv(vertical)
        i, j = horizontal_uv.astype(int), vertical_uv.astype(int)
        tx, ty = (horizontal_uv - i)[:, None], (vertical_uv - j)[:, None]
        patch = strip[:, face * size:(face + 1) * size, :]
        i1, j1 = np.minimum(i + 1, size - 1), np.minimum(j + 1, size - 1)
        a = patch[j, i] * (1 - tx) + patch[j, i1] * tx
        b = patch[j1, i] * (1 - tx) + patch[j1, i1] * tx
        image[mask, :3] = a * (1 - ty) + b * ty
    assert np.isfinite(image).all()
    destination.parent.mkdir(exist_ok=True, parents=True)
    destination.write_bytes(image.tobytes())
    print(f"{width}x{height}, linear RGBA16F, source SHA256 {hashlib.sha256(source.read_bytes()).hexdigest()}")


if __name__ == "__main__":
    source = ROOT.parent / "ASStore26/RealVolumetric/project/Assets/RealVolumetric/Samples/Cathedral/Cathedral/ReflectionProbe-0.exr"
    convert(source, ROOT / "public/lighting/cathedral.rgba16f")
