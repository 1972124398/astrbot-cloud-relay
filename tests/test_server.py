from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from aiohttp.test_utils import TestClient, TestServer

from server import Inbox, RETENTION, create_app, digest, write_clients


class RelayTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.registry = Path(temp.name) / "clients.json"
        self.database = Path(temp.name) / "relay.sqlite"
        self.publisher = {"Authorization": "Bearer " + "a" * 43}
        self.consumer = {"Authorization": "Bearer " + "b" * 43}
        self.outsider = {"Authorization": "Bearer " + "c" * 43}
        self.clients = {
            "codex-laptop": {
                "key_hash": digest("a" * 43),
                "inbox": "astrbot-main",
                "topics": ["codex.report"],
                "consume": False,
            },
            "astrbot-main": {
                "key_hash": digest("b" * 43),
                "inbox": "astrbot-main",
                "topics": [],
                "consume": True,
            },
            "other": {
                "key_hash": digest("c" * 43),
                "inbox": "astrbot-other",
                "topics": [],
                "consume": True,
            },
        }
        write_clients(self.registry, self.clients)
        self.http = TestClient(TestServer(create_app(self.database, self.registry)))
        await self.http.start_server()
        self.addAsyncCleanup(self.http.close)

    async def test_topic_and_inbox_permissions_and_idempotent_ack(self):
        event = {
            "event_id": "report:1",
            "topic": "codex.report",
            "payload": {"text": "完成"},
        }
        async with self.http.post(
            "/v1/events", json=event, headers=self.publisher
        ) as res:
            self.assertEqual(res.status, 202)
            sequence = (await res.json())["seq"]
        async with self.http.post(
            "/v1/events", json=event, headers=self.publisher
        ) as res:
            self.assertEqual(res.status, 200)
            self.assertEqual(await res.json(), {"seq": sequence, "duplicate": True})
        async with self.http.post(
            "/v1/events",
            json={**event, "topic": "other.topic"},
            headers=self.publisher,
        ) as res:
            self.assertEqual(res.status, 403)
        async with self.http.get("/v1/inbox", headers=self.publisher) as res:
            self.assertEqual(res.status, 403)
        async with self.http.post(
            "/v1/ack", json={"sequences": [sequence]}, headers=self.outsider
        ) as res:
            self.assertEqual(res.status, 200)
        async with self.http.get("/v1/inbox", headers=self.consumer) as res:
            (item,) = (await res.json())["events"]
            self.assertEqual(item["source"], "codex-laptop")
            self.assertEqual(item["payload"], event["payload"])
        for _ in range(2):
            async with self.http.post(
                "/v1/ack", json={"sequences": [sequence]}, headers=self.consumer
            ) as res:
                self.assertEqual(res.status, 200)
        async with self.http.get("/v1/inbox", headers=self.consumer) as res:
            self.assertEqual(await res.json(), {"events": []})

    async def test_credential_reload_revokes_and_fails_closed(self):
        async with self.http.get("/v1/inbox", headers=self.consumer) as res:
            self.assertEqual(res.status, 200)
        write_clients(self.registry, {"invalid": {}})
        async with self.http.get("/v1/inbox", headers=self.consumer) as res:
            self.assertEqual(res.status, 503)
        self.clients.pop("astrbot-main")
        write_clients(self.registry, self.clients)
        async with self.http.get("/v1/inbox", headers=self.consumer) as res:
            self.assertEqual(res.status, 401)
        async with self.http.get("/v1/inbox", headers=self.outsider) as res:
            self.assertEqual(res.status, 200)


class RetentionTests(unittest.TestCase):
    def test_expired_events_are_hidden_before_the_idle_cleanup_runs(self):
        store = Inbox(":memory:")
        self.addCleanup(store.db.close)
        with patch("server.time.time", return_value=1000):
            store.put("target", "device", "message:1", "test", {"content": "expired"})
        with patch("server.time.time", return_value=1000 + RETENTION):
            self.assertEqual(store.read("target", 0), [])
            store.prune()
        self.assertEqual(
            store.db.execute("SELECT count(*) FROM events").fetchone()[0], 0
        )
