# Switch the f13 AI node to Qwen4-35B-A3B UD-IQ4_XS (2026-12-04). Backup next to config.json.
import json, shutil, time
d = r"C:\ProgramData\AutoRig\ai-node"
p = d + r"\config.json"
shutil.copy2(p, p + ".bak-qwen4-" + time.strftime("%Y%m%d-%H%M%S"))
c = json.load(open(p, encoding="utf-8-sig"))
c["_comment"] = c.get("_comment", "") + (" 2026-12-04: card is now an RTX 3080 Ti; switched to qwen4-35b-a3b UD-IQ4_XS"
    " (32 GB RAM box: Q4_K_XL experts do not fit), llama.cpp b12973 CUDA 13, MoE experts in RAM + 3000 MiB GPU cache."
    " Rollback: restore config.json.bak-qwen4-*.")
c.update({
    "model_id": "qwen4-35b-a3b",
    "weights": d + r"\models\Qwen4-35B-A3B-UD-IQ4_XS-00001-of-00002.gguf",
    "mmproj": d + r"\models\qwen4-35b-a3b-mmproj-F16.gguf",
    "context_tokens": 8192, "max_output_tokens": 4096, "reasoning": "off",
    "vram_need_mb": 6200, "llama_server": d + r"\llama-b12973\llama-server.exe",
    "extra_llama_args": ["--n-cpu-moe", "99", "--moe-cache-mib", "3000", "-fa", "on", "--load-mode", "mmap",
                         "--lazy-mode", "on", "-ot", "per_layer_token_embd=CPU"],
    "title": "Qwen4 35B-A3B", "uncensored": False,
})
open(p, "w", encoding="utf-8").write(json.dumps(c, ensure_ascii=False, indent=4))
print("config switched")
