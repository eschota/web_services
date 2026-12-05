import os, shutil, time
os.environ["HF_HOME"] = r"X:\orbit\nvs\hf"
from huggingface_hub import hf_hub_download
dst = r"C:\ProgramData\AutoRig\mini3d\models\tencent\Hunyuan3D-2mini"
for sub in ("hunyuan3d-dit-v2-mini", "hunyuan3d-dit-v2-mini-turbo"):
    os.makedirs(os.path.join(dst, sub), exist_ok=True)
    for f in ("config.yaml", "model.fp16.safetensors"):
        t = time.time()
        src = hf_hub_download("tencent/Hunyuan3D-2mini", f"{sub}/{f}", local_files_only=True)
        out = os.path.join(dst, sub, f)
        shutil.copyfile(src, out + ".part"); os.replace(out + ".part", out)
        print(sub, f, os.path.getsize(out), round(time.time() - t, 1), "s", flush=True)
