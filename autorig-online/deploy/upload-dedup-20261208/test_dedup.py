"""Stand test of upload_dedup: own temp index, own in-memory task table. Usage: test_dedup.py <dir with upload_dedup.py>"""
import asyncio, os, sys, tempfile
os.environ["AUTORIG_UPLOAD_HASH_DB"] = os.path.join(tempfile.mkdtemp(), "h.sqlite3")
sys.path.insert(0, sys.argv[1])
import upload_dedup as U
from sqlalchemy import Column, String, Boolean
from sqlalchemy.orm import declarative_base
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
Base = declarative_base()
class Task(Base):
    __tablename__ = "tasks"
    id = Column(String, primary_key=True); owner_type = Column(String); owner_id = Column(String); status = Column(String); is_public = Column(Boolean, default=True)
fails = 0
def ok(name, cond):
    global fails; fails += not cond; print("PASS" if cond else "FAIL", name)
async def main():
    eng = create_async_engine("sqlite+aiosqlite://")
    async with eng.begin() as c: await c.run_sync(Base.metadata.create_all)
    async with AsyncSession(eng) as db:
        def add(i, ot, oid, st): db.add(Task(id=i, owner_type=ot, owner_id=oid, status=st))
        add("t1", "anon", "A", "processing"); add("t2", "anon", "B", "done"); add("t3", "anon", "A", "error")
        add("t5", "anon", "A", "done"); db.add(Task(id="t6", owner_type="anon", owner_id="B", status="done", is_public=False)); add("t7", "anon", "C", "done"); await db.commit()
        U.remember("h6", "t6", "anon", "B", "t_pose", "rig", 10, at=100)
        U.remember("h1", "t7", "anon", "C", "t_pose", "rig", 10, at=300)
        U.remember("h1", "t1", "anon", "A", "t_pose", "rig", 10, at=100)
        U.remember("h2", "t2", "anon", "B", "t_pose", "rig", 10, at=100)
        U.remember("h3", "t3", "anon", "A", "t_pose", "rig", 10, at=100)
        U.remember("h4", "t4-deleted", "anon", "A", "t_pose", "rig", 10, at=100)
        U.remember("h1", "t5", "anon", "A", "t_pose", "rig", 10, at=200)
        f = lambda sha, oid="A", it="t_pose", intent="rig", ot="anon": U.existing_task(db, Task, sha256=sha, owner_type=ot, owner_id=oid, input_type=it, intent=intent)
        ok("same owner, same bytes -> the newest live task", getattr(await f("h1"), "id", None) == "t5")
        ok("own task wins over a newer one of someone else", getattr(await f("h1"), "id", None) == "t5")
        ok("another person -> the newest public task", getattr(await f("h1", "B"), "id", None) == "t7")
        ok("a stranger is sent to someone's public task", getattr(await f("h2", "A"), "id", None) == "t2")
        ok("... and may download it", U.shared_with("t2", "anon", "A") and not U.shared_with("t2", "anon", "C"))
        ok("the owner of a task needs no share row", not U.shared_with("t5", "anon", "A"))
        ok("a private task is not an answer for a stranger", await f("h6", "A") is None and not U.shared_with("t6", "anon", "A"))
        ok("a private task is an answer for its owner", getattr(await f("h6", "B"), "id", None) == "t6")
        ok("a failed task is not an answer", await f("h3") is None)
        ok("a deleted task is not an answer", await f("h4") is None)
        ok("other bytes -> a new task", await f("zz") is None)
        ok("another task type -> a new task", await f("h1", it="a_pose") is None)
        ok("convert is not rig", await f("h1", intent="convert") is None)
        ok("user with the same id text is another person: the newest public task", getattr(await f("h1", ot="user"), "id", None) == "t7")
        os.environ["AUTORIG_UPLOAD_DEDUP"] = "0"; ok("switch off", await f("h1") is None); os.environ["AUTORIG_UPLOAD_DEDUP"] = "1"
        import sqlite3; c = sqlite3.connect(os.environ["AUTORIG_UPLOAD_HASH_DB"])
        ok("hits recorded", c.execute("select count(*) from hits").fetchone()[0] == 6)
        ok("no owner id in the index", not [r for r in c.execute("select owner from uploads") if r[0] in ("A", "B")])
        U.remember(None, "x", "anon", "A", "t_pose", "rig"); ok("no hash -> nothing written", c.execute("select count(*) from uploads").fetchone()[0] == 7)
asyncio.run(main()); print("all passed" if not fails else f"{fails} FAILED"); sys.exit(bool(fails))
