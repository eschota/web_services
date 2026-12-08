"""Fill the upload hash index from what the server already knows: the V3 dispatch outbox keeps the sha256 of the
original upload of every V3 task. Re-runnable (INSERT OR IGNORE). Usage: backfill.py <backend dir> [--apply]"""
import json, sqlite3, sys, datetime
sys.path.insert(0, sys.argv[1])
import upload_dedup as U
APPLY = "--apply" in sys.argv
out = sqlite3.connect("file:/srv/autorig/data/v3-intake/dispatch-outbox.sqlite3?mode=ro", uri=True)
db = sqlite3.connect("file:/srv/autorig/data/db/autorig.db?mode=ro", uri=True)
tasks = {r[0]: r[1:] for r in db.execute("select id,owner_type,owner_id,input_type,created_at,input_bytes from tasks where pipeline_kind='v3'")}
n = skip = 0
for task_id, man in out.execute("select task_id, source_manifest_json from v3_dispatch_outbox order by created_at"):
    m = json.loads(man); o = m.get("original") or {}; nz = m.get("normalization") or {}
    sha = o.get("sha256") or nz.get("obj_sha256")
    if not sha or task_id not in tasks or m.get("origin") not in ("website", "api"):
        skip += 1; continue
    ot, oid, it, created, size = tasks[task_id]
    at = datetime.datetime.fromisoformat(str(created)).replace(tzinfo=datetime.timezone.utc).timestamp()
    intent = "convert" if '"requested_intent":"convert"' in man else "rig"
    if APPLY:
        U.remember(sha, task_id, ot, oid, it or "t_pose", intent, o.get("bytes") or size, at)
    n += 1
print("apply" if APPLY else "dry", "rows", n, "skipped", skip)
if APPLY:
    c = sqlite3.connect(str(U.DB_PATH)); print("index now", c.execute("select count(*), count(distinct sha256) from uploads").fetchone())
