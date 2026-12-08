"""Step 2: the page keeps «private» and «delete» for the real owner. Usage: patch_rights2.py <task_downloads_v3.py> <t4/app.js>"""
import pathlib, sys
p = pathlib.Path(sys.argv[1]); s = p.read_text(encoding="utf-8")
a = '''("allowed", "status", "reason", "signed_in", "owner", "admin",'''
assert s.count(a) == 1 and '"task_owner", "admin"' not in s
s = s.replace(a, '''("allowed", "status", "reason", "signed_in", "owner", "task_owner", "admin",'''); p.write_text(s, encoding="utf-8")
p = pathlib.Path(sys.argv[2]); s = p.read_text(encoding="utf-8")
a = '''  return { owner: !!(a.owner || a.admin), paid:'''
assert s.count(a) == 1
s = s.replace(a, '''  // access.owner = may change the task (everyone in a public task, 2026-12-08); task_owner = its real owner
  return { owner: !!((a.task_owner !== undefined ? a.task_owner : a.owner) || a.admin), paid:'''); p.write_text(s, encoding="utf-8")
print("patched")
