"""Owner 2026-12-08: «у нас любой может делать что угодно в любом таске, пока он не переведен в приватный режим» /
«Да, открой всем». In a PUBLIC task every visitor has the owner's rights to change it (rig tools of the agent, task
card writes, joints, parts, blueprint, re-rig button). Downloads keep their own rule (the real owner + subscription).
A private task opens only for its owner, so nothing changes there.
Usage: patch_rights.py <task_downloads_v3.py> <rerig_on_open.py> <mt/task_agent.py>"""
import pathlib, sys
def patch(path, pairs, guard):
    p = pathlib.Path(path); s = p.read_text(encoding="utf-8"); assert guard not in s, path
    for a, b in pairs:
        assert s.count(a) == 1, (path, s.count(a), a[:60]); s = s.replace(a, b)
    p.write_text(s, encoding="utf-8"); print("patched", p)
patch(sys.argv[1], [(
'''    doc = {"signed_in": user is not None, "admin": admin and not view_free, "view_as_free": view_free,
           "can_view_as": admin, "owner": owner or view_free, "subscription_active": subscribed,
''', '''    # Public task = everyone may change it (owner 2026-12-08): `owner` in the document is what the Motion Transfer
    # services read as «may edit». The download decision below still asks for the real owner (`owner`).
    public_task = getattr(task, "is_public", True) is not False
    doc = {"signed_in": user is not None, "admin": admin and not view_free, "view_as_free": view_free,
           "can_view_as": admin, "owner": owner or view_free or public_task, "task_owner": owner or view_free,
           "subscription_active": subscribed,
''')], "public_task")
patch(sys.argv[2], [(
'''    if not (is_admin or owner_type == "anon" or (user_email and owner_id == str(user_email).lower())):''',
'''    public_task = getattr(task, "is_public", True) is not False       # owner 2026-12-08: a public task is open to all
    if not (is_admin or public_task or owner_type == "anon" or (user_email and owner_id == str(user_email).lower())):''')], "public_task")
patch(sys.argv[3], [(
'''    """Is this visitor the creator of the task (account or anon_id)? GET /api/task/{id}/purchases carries is_owner."""
    async with httpx.AsyncClient(timeout=6, follow_redirects=False) as client:
        reply = await client.get(f"{SITE}/api/task/{task_id}/purchases", headers=_forward(request))
    return reply.status_code == 200 and bool((reply.json() or {}).get("is_owner"))
''', '''    """May this visitor change the task? Its creator or an administrator - and, since 2026-12-08 (owner: «любой может
    делать что угодно в любом таске, пока он не переведен в приватный режим»), anyone while the task is public:
    GET /api/task/{id}/downloads-v3 `access.owner` says so (a private task answers 404 to a stranger)."""
    async with httpx.AsyncClient(timeout=6, follow_redirects=False) as client:
        reply = await client.get(f"{SITE}/api/task/{task_id}/downloads-v3", headers=_forward(request))
        if reply.status_code == 200:
            acc = (reply.json() or {}).get("access") or {}
            return bool(acc.get("owner") or acc.get("admin"))
        reply = await client.get(f"{SITE}/api/task/{task_id}/purchases", headers=_forward(request))
    return reply.status_code == 200 and bool((reply.json() or {}).get("is_owner"))
''')], "2026-12-08")
