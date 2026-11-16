"""«My models» (owner 2026-11-17): deleting a model, like the private mode, needs an active subscription; admins delete
as before. No real files, Telegram or sweeper: the routes run on a temporary database.
    cd backend && python3 -m unittest tests.test_my_tasks_paid_delete"""
import json
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from fastapi import FastAPI, Request
from fastapi.testclient import TestClient
from sqlalchemy import Boolean, Column, DateTime, String
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.orm import declarative_base, sessionmaker

import my_tasks_routes as routes
import task_privacy

Base = declarative_base()
FREE, PAID, ADMIN = "free@example.com", "paid@example.com", "boss@example.com"
T_FREE, T_PAID, T_ANON, T_REVIEW = ("11111111-1111-4111-8111-111111111111", "22222222-2222-4222-8222-222222222222",
                                    "33333333-3333-4333-8333-333333333333", "44444444-4444-4444-8444-444444444444")


class Task(Base):
    __tablename__ = "tasks"
    id = Column(String, primary_key=True)
    owner_type = Column(String)
    owner_id = Column(String)
    status = Column(String)
    is_public = Column(Boolean)
    created_at = Column(DateTime)
    updated_at = Column(DateTime)
    poster_llm_title = Column(String)
    content_rating = Column(String)
    pipeline_kind = Column(String)


def user(email):
    if not email:
        return None
    paid = email == PAID
    return SimpleNamespace(email=email, autorig_subscription_status="active" if paid else None,
                           autorig_subscription_period_end=datetime.utcnow() + timedelta(days=9) if paid else None)


class PaidDelete(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        root = Path(cls.tmp.name)
        cls.pending = root / "pending.json"
        cls.engine = create_async_engine(f"sqlite+aiosqlite:///{(root / 't.db').as_posix()}")
        cls.Session = sessionmaker(cls.engine, class_=AsyncSession, expire_on_commit=False)
        cls.patches = [patch.object(routes, "PENDING_PATH", cls.pending),
                       patch.object(routes, "_ensure_sweeper", lambda *a, **k: None),
                       patch.object(task_privacy, "audit", lambda *a, **k: None),
                       patch.object(task_privacy.INDEX, "invalidate", lambda *a, **k: None)]
        for p in cls.patches:
            p.start()

        async def get_db():
            async with cls.Session() as db:
                yield db

        async def current(request: Request):
            return user(request.headers.get("x-user"))

        app = FastAPI()

        @app.on_event("startup")
        async def make():
            async with cls.engine.begin() as con:
                await con.run_sync(Base.metadata.create_all)
            async with cls.Session() as db:
                old = datetime.utcnow() - timedelta(days=2)
                for tid, kind, owner, status in ((T_FREE, "user", FREE, "done"), (T_PAID, "user", PAID, "done"),
                                                 (T_ANON, "anon", "cookie-1", "done"),
                                                 (T_REVIEW, "user", FREE, "needs_review")):
                    db.add(Task(id=tid, owner_type=kind, owner_id=owner, status=status, is_public=True, created_at=old,
                                updated_at=old, pipeline_kind="v3"))
                await db.commit()

        routes.install(app, get_current_user=current, get_db=get_db, static_html_response=lambda name: None,
                       thumb_url_for=lambda tid: f"/thumb/{tid}", delete_artifacts=lambda task: (0, 0),
                       delete_record=lambda *a, **k: None, is_admin_email=lambda e: e == ADMIN, user_model=None,
                       task_model=Task)
        cls.http = TestClient(app)
        cls.http.__enter__()

    @classmethod
    def tearDownClass(cls):
        cls.http.__exit__(None, None, None)
        for p in cls.patches:
            p.stop()
        cls.tmp.cleanup()

    def setUp(self):
        self.pending.write_text("{}")

    def waiting(self):
        return set(json.loads(self.pending.read_text()))

    def test_free_owner_is_told_to_subscribe(self):
        r = self.http.delete(f"/api/my/tasks/{T_FREE}", headers={"x-user": FREE})
        self.assertEqual(r.status_code, 402)
        self.assertEqual(r.json()["detail"]["error_string"], "subscription_required")
        self.assertEqual(self.waiting(), set())
        r = self.http.post("/api/my/tasks/bulk", headers={"x-user": FREE}, json={"ids": [T_FREE], "action": "delete"})
        self.assertEqual(r.status_code, 402)
        self.assertEqual(self.waiting(), set())

    def test_anonymous_owner_is_told_to_subscribe(self):
        r = self.http.delete(f"/api/my/tasks/{T_ANON}", cookies={"anon_id": "cookie-1"})
        self.assertEqual(r.status_code, 402)
        self.assertEqual(self.waiting(), set())

    def test_stranger_still_sees_no_task(self):
        r = self.http.delete(f"/api/my/tasks/{T_FREE}", headers={"x-user": PAID})
        self.assertEqual(r.status_code, 404)

    def test_subscriber_deletes_and_restores(self):
        r = self.http.delete(f"/api/my/tasks/{T_PAID}", headers={"x-user": PAID})
        self.assertEqual((r.status_code, r.json()["ok"]), (200, True))
        self.assertEqual(self.waiting(), {T_PAID})
        r = self.http.post(f"/api/my/tasks/{T_PAID}/restore", headers={"x-user": PAID})
        self.assertEqual((r.status_code, r.json()["is_public"]), (200, True))
        self.assertEqual(self.waiting(), set())

    def test_admin_deletes_for_a_support_request(self):
        r = self.http.delete(f"/api/my/tasks/{T_ANON}", headers={"x-user": ADMIN})
        self.assertEqual(r.status_code, 200)
        self.assertEqual(self.waiting(), {T_ANON})
        self.http.post(f"/api/my/tasks/{T_ANON}/restore", headers={"x-user": ADMIN})

    def test_list_tells_the_page_and_shows_no_review_status(self):
        free = self.http.get("/api/my/tasks", headers={"x-user": FREE}).json()
        paid = self.http.get("/api/my/tasks", headers={"x-user": PAID}).json()
        self.assertEqual((free["can_delete"], free["can_private"]), (False, False))
        self.assertEqual((paid["can_delete"], paid["can_private"]), (True, True))
        self.assertEqual({i["task_id"]: i["status"] for i in free["items"]}, {T_FREE: "done", T_REVIEW: "done"})

    def test_switch_gives_the_free_delete_back(self):
        with patch.object(routes, "DELETE_REQUIRES_SUBSCRIPTION", False):
            r = self.http.delete(f"/api/my/tasks/{T_REVIEW}", headers={"x-user": FREE})
            self.assertEqual(r.status_code, 200)
            self.assertEqual(self.http.get("/api/my/tasks", headers={"x-user": FREE}).json()["can_delete"], True)
            self.http.post(f"/api/my/tasks/{T_REVIEW}/restore", headers={"x-user": FREE})


if __name__ == "__main__":
    unittest.main()
