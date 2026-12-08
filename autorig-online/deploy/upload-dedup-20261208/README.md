# Upload dedup (owner 2026-12-08)
`backend/upload_dedup.py` + patch of `/api/task/create` in `main.py` (`patch_main.py`). Index: `/srv/autorig/data/var/upload-hashes.sqlite3`
(`uploads`: sha256, task, owner hash, type, intent; `hits`: every redirect). `backfill.py <backend> --apply` fills it from the V3 outbox.
Same owner + same bytes + same task kind + task not failed -> existing task id. Admins are never redirected. Off: `AUTORIG_UPLOAD_DEDUP=0`.
Rollback: `main.py.bak-20261208-dedup` + restart autorig-storage. Test: `test_dedup.py <dir>` (13 checks).
