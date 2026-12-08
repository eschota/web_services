"""main.py step 2 (owner 2026-12-08 «перенаправляй всех»): whoever uploaded the same file may download the task's files.
Usage: patch_main2.py <path to main.py>"""
import pathlib, sys
p = pathlib.Path(sys.argv[1]); s = p.read_text(encoding="utf-8")
assert "upload_dedup.shared_with" not in s and "upload_dedup.existing_task" in s
def sub(a, b):
    global s
    assert s.count(a) == 1, (s.count(a), a[:70]); s = s.replace(a, b)
sub("""    anon_id = _effective_anon_id(request)
    return bool(task.owner_type == "anon" and anon_id and task.owner_id == anon_id)
""", """    anon_id = _effective_anon_id(request)
    if task.owner_type == "anon" and anon_id and task.owner_id == anon_id:
        return True
    # The same file uploaded again by someone else opens this task (upload_dedup): they hold the source, so the
    # files are theirs to download too. Changing the task stays with its owner (_is_task_owner_or_admin).
    import upload_dedup

    if user and upload_dedup.shared_with(task.id, "user", user.email):
        return True
    return bool(anon_id and upload_dedup.shared_with(task.id, "anon", anon_id))
""")
sub("""        # The same file again (owner 2026-12-08): every upload is hashed; the same bytes from the same person
        # for the same kind of task open the task that already exists instead of a new one. Administrators are
""", """        # The same file again (owner 2026-12-08): every upload is hashed; the same bytes for the same kind of
        # task open the task that already exists (the person's own, else anyone's public one). Administrators are
""")
sub("""({same.status}) of the same owner: no new task")""", """({same.status}, {'own' if same.owner_id == owner_id and same.owner_type == owner_type else 'of another person'}): no new task")""")
p.write_text(s, encoding="utf-8"); print("patched", p)
