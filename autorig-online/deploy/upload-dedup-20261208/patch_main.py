"""main.py: /api/task/create hashes every upload and answers with the owner's existing task for the same bytes.
Usage: patch_main.py <path to main.py>"""
import pathlib, sys
p = pathlib.Path(sys.argv[1]); s = p.read_text(encoding="utf-8")
assert "upload_dedup" not in s
def sub(a, b, n=1):
    global s
    assert s.count(a) == n, (s.count(a), a[:70]); s = s.replace(a, b)
sub('''    uploaded_bytes: Optional[int] = None
    animal_type: Optional[str] = None
    rig_mode: Optional[str] = None
    rig_v2_detection_meta''', '''    uploaded_bytes: Optional[int] = None
    upload_sha256: Optional[str] = None                 # the bytes as sent (upload_dedup, owner 2026-12-08)
    animal_type: Optional[str] = None
    rig_mode: Optional[str] = None
    rig_v2_detection_meta''')
sub('''        uploaded_bytes = 0
        try:
            with open(filepath, "wb") as f:
                while True:
                    chunk = await file.read(1024 * 1024)
                    if not chunk:
                        break
                    uploaded_bytes += len(chunk)
''', '''        uploaded_bytes = 0
        upload_hasher = hashlib.sha256()
        try:
            with open(filepath, "wb") as f:
                while True:
                    chunk = await file.read(1024 * 1024)
                    if not chunk:
                        break
                    upload_hasher.update(chunk)
                    uploaded_bytes += len(chunk)
''')
sub('''        # Generate public URL (URL-encode filename for special chars, spaces, cyrillic)
        from urllib.parse import quote
        final_url = f"{APP_URL}/u/{upload_token}/{quote(filename)}"
''', '''        # The same file again (owner 2026-12-08): every upload is hashed; the same bytes from the same person
        # for the same kind of task open the task that already exists instead of a new one. Administrators are
        # not redirected (pipeline tests re-upload the same litmus models).
        import upload_dedup

        upload_sha256 = upload_hasher.hexdigest()
        if not (user and is_admin_email(user.email)):
            same = await upload_dedup.existing_task(
                db, Task, sha256=upload_sha256, owner_type=owner_type, owner_id=owner_id,
                input_type=input_type, intent=pipeline)
            if same is not None:
                shutil.rmtree(upload_dir, ignore_errors=True)
                print(f"[Upload dedup] {upload_sha256[:12]} ({uploaded_bytes} bytes) is task {same.id} "
                      f"({same.status}) of the same owner: no new task")
                return TaskCreateResponse(task_id=same.id, status=same.status, message=None)

        # Generate public URL (URL-encode filename for special chars, spaces, cyrillic)
        from urllib.parse import quote
        final_url = f"{APP_URL}/u/{upload_token}/{quote(filename)}"
''')
sub('''        _save_preflight_render_image(task.id, preflight_render_image_data_url
                                     or _pop_preflight_render_image_from_meta(rig_v2_detection_meta))
        return TaskCreateResponse(task_id=task.id, status=task.status, message=None)
''', '''        if upload_sha256:
            import upload_dedup

            upload_dedup.remember(upload_sha256, task.id, owner_type, owner_id, input_type, pipeline, uploaded_bytes)
        _save_preflight_render_image(task.id, preflight_render_image_data_url
                                     or _pop_preflight_render_image_from_meta(rig_v2_detection_meta))
        return TaskCreateResponse(task_id=task.id, status=task.status, message=None)
''')
sub('''    if error and not task:
        raise HTTPException(status_code=500, detail=error)

    _save_preflight_render_image(task.id, preflight_render_image_data_url)
''', '''    if error and not task:
        raise HTTPException(status_code=500, detail=error)

    if upload_sha256:
        import upload_dedup

        upload_dedup.remember(upload_sha256, task.id, owner_type, owner_id, input_type, pipeline, uploaded_bytes)
    _save_preflight_render_image(task.id, preflight_render_image_data_url)
''')
p.write_text(s, encoding="utf-8"); print("patched", p)
