"""task_downloads_v3.py: whoever uploaded the very file a task was made from counts as its owner in download_access
(downloads, and through /downloads-v3 `access.owner` the agent's rig tools). Usage: patch_downloads3.py <file>"""
import pathlib, sys
p = pathlib.Path(sys.argv[1]); s = p.read_text(encoding="utf-8")
a = '''                 or (task.owner_type == "anon" and anon_id and task.owner_id == anon_id))
    subscribed = '''
assert s.count(a) == 1 and "upload_dedup" not in s
s = s.replace(a, '''                 or (task.owner_type == "anon" and anon_id and task.owner_id == anon_id))
    if not owner:                 # the same file uploaded again opens this task (upload_dedup, owner 2026-12-08)
        import upload_dedup

        owner = bool((email and upload_dedup.shared_with(str(task.id), "user", email))
                     or (anon_id and upload_dedup.shared_with(str(task.id), "anon", anon_id)))
    subscribed = ''')
p.write_text(s, encoding="utf-8"); print("patched", p)
