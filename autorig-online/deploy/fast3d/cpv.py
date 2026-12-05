import os, shutil
os.environ["HF_HOME"] = r"X:\orbit\nvs\hf"
from huggingface_hub import hf_hub_download
for root in (r"C:\ProgramData\AutoRig\mini3d\models", r"C:\ProgramData\AutoRig\fast3d\models"):
    d = os.path.join(root, "tencent", "Hunyuan3D-2mini", "hunyuan3d-vae-v2-mini-turbo"); os.makedirs(d, exist_ok=True)
    for f in ("config.yaml", "model.fp16.safetensors"):
        src = hf_hub_download("tencent/Hunyuan3D-2mini", f"hunyuan3d-vae-v2-mini-turbo/{f}", local_files_only=True)
        out = os.path.join(d, f)
        if not os.path.exists(out):
            shutil.copyfile(src, out + ".part"); os.replace(out + ".part", out)
        print(out, os.path.getsize(out))
import hashlib
print(hashlib.sha256(open(out, "rb").read()).hexdigest())
