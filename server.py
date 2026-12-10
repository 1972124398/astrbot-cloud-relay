"""A durable, authenticated JSON relay with one logical consumer per inbox."""

import argparse
import asyncio
import hashlib
import json
import logging
import os
import re
import secrets
import sqlite3
import tempfile
import time
from pathlib import Path

from aiohttp import web

MAX_BODY = 128 * 1024
MAX_PENDING = 1024
MAX_BATCH = 16
RETENTION = 7 * 24 * 60 * 60
NAME = re.compile(r"[a-z0-9][a-z0-9_.-]{0,63}")
EVENT_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,159}")
TOKEN = re.compile(r"[A-Za-z0-9_-]{32,128}")
TOKEN_HASH = re.compile(r"[0-9a-f]{64}")
LOG = logging.getLogger(__name__)


def digest(value):
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def valid(pattern, value):
    return isinstance(value, str) and pattern.fullmatch(value) is not None


class Inbox:
    def __init__(self, path):
        self.db = sqlite3.connect(path)
        self.db.row_factory = sqlite3.Row
        self.db.executescript("""
            PRAGMA journal_mode = WAL;
            PRAGMA secure_delete = ON;
            CREATE TABLE IF NOT EXISTS events (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                inbox TEXT NOT NULL,
                source TEXT NOT NULL,
                event_id TEXT NOT NULL,
                topic TEXT NOT NULL,
                payload TEXT,
                signature TEXT NOT NULL,
                created INTEGER NOT NULL,
                UNIQUE (inbox, source, event_id)
            );
            CREATE INDEX IF NOT EXISTS delivery ON events(inbox, seq)
                WHERE payload IS NOT NULL;
            CREATE INDEX IF NOT EXISTS expiration ON events(created);
        """)

    def put(self, inbox, source, event_id, topic, payload):
        body = json.dumps(payload, ensure_ascii=True, sort_keys=True, allow_nan=False)
        signature = digest(topic + "\n" + body)
        now = int(time.time())
        with self.db:
            self.db.execute("DELETE FROM events WHERE created <= ?", (now - RETENTION,))
            old = self.db.execute(
                "SELECT seq, signature FROM events WHERE inbox=? AND source=? AND event_id=?",
                (inbox, source, event_id),
            ).fetchone()
            if old:
                if old["signature"] != signature:
                    raise web.HTTPConflict(
                        text="Event ID already used with other content"
                    )
                return old["seq"], True
            count = self.db.execute(
                "SELECT count(*) FROM events WHERE inbox=? AND payload IS NOT NULL",
                (inbox,),
            ).fetchone()[0]
            if count >= MAX_PENDING:
                raise web.HTTPTooManyRequests(headers={"Retry-After": "30"})
            row = self.db.execute(
                """INSERT INTO events (inbox, source, event_id, topic, payload, signature, created)
                   VALUES (?, ?, ?, ?, ?, ?, ?)""",
                (inbox, source, event_id, topic, body, signature, now),
            )
            return row.lastrowid, False

    def read(self, inbox, after):
        rows = self.db.execute(
            """SELECT seq, source, event_id, topic, created, payload FROM events
               WHERE inbox=? AND payload IS NOT NULL AND seq>? AND created>?
               ORDER BY seq LIMIT ?""",
            (inbox, after, int(time.time()) - RETENTION, MAX_BATCH),
        ).fetchall()
        return [{**dict(row), "payload": json.loads(row["payload"])} for row in rows]

    def prune(self):
        with self.db:
            self.db.execute(
                "DELETE FROM events WHERE created <= ?", (int(time.time()) - RETENTION,)
            )
        self.db.execute("PRAGMA wal_checkpoint(TRUNCATE)")

    def ack(self, inbox, sequences):
        with self.db:
            self.db.executemany(
                "UPDATE events SET payload=NULL WHERE inbox=? AND seq=?",
                [(inbox, seq) for seq in sequences],
            )


async def json_object(request):
    try:
        value = await request.json()
        if not isinstance(value, dict):
            raise ValueError
        # Reject non-standard numbers and strings that cannot be encoded as UTF-8.
        json.dumps(value, ensure_ascii=False, allow_nan=False).encode("utf-8")
        return value
    except (ValueError, RecursionError):
        raise web.HTTPBadRequest(text="Expected a valid UTF-8 JSON object") from None


class ClientRegistry:
    """Reload credentials after an atomic update to the file by the CLI."""

    def __init__(self, path):
        self.path = path
        self.stamp = None
        self.credentials = {}

    def lookup(self, token):
        try:
            stat = self.path.stat()
        except FileNotFoundError:
            self.stamp = None
            self.credentials = {}
            return None
        stamp = (stat.st_ino, stat.st_mtime_ns, stat.st_size)
        if stamp != self.stamp:
            # A failed read must never authorize with a stale credential snapshot.
            clients = read_clients(self.path)
            self.credentials = {
                client["key_hash"]: (name, client) for name, client in clients.items()
            }
            self.stamp = stamp
        return self.credentials.get(digest(token))


def create_app(database, clients_path):
    registry = ClientRegistry(clients_path)
    store = Inbox(database)

    def authenticate(request, permission):
        scheme, _, token = request.headers.get("Authorization", "").partition(" ")
        if scheme != "Bearer" or not valid(TOKEN, token):
            raise web.HTTPUnauthorized()
        try:
            identity = registry.lookup(token)
        except (ValueError, OSError, AttributeError, KeyError, TypeError):
            raise web.HTTPServiceUnavailable(
                text="Credential registry unavailable"
            ) from None
        if identity is None:
            raise web.HTTPUnauthorized()
        if not identity[1].get(permission):
            raise web.HTTPForbidden()
        return identity

    async def health(request):
        return web.json_response(
            {"ok": True, "protocol": 1, "features": ["directed-delivery"]}
        )

    async def publish(request):
        source, client = authenticate(request, "topics")
        data = await json_object(request)
        event_id, topic, payload = (
            data.get(key) for key in ("event_id", "topic", "payload")
        )
        if (
            set(data) - {"event_id", "topic", "payload", "destination"}
            or not valid(EVENT_ID, event_id)
            or not valid(NAME, topic)
            or not isinstance(payload, dict)
        ):
            raise web.HTTPBadRequest(text="Invalid event ID, topic or payload")
        if topic not in client["topics"]:
            raise web.HTTPForbidden()
        inbox = client["inbox"]
        if "destination" in data:
            inbox = data["destination"]
            if not valid(NAME, inbox):
                raise web.HTTPBadRequest(text="Invalid destination")
            if topic not in client.get("routes", {}).get(inbox, ()):
                raise web.HTTPForbidden()
        elif topic in {
            item for topics in client.get("routes", {}).values() for item in topics
        }:
            raise web.HTTPForbidden(
                text="This topic requires an authorized destination"
            )
        seq, duplicate = store.put(inbox, source, event_id, topic, payload)
        return web.json_response(
            {"seq": seq, "duplicate": duplicate}, status=200 if duplicate else 202
        )

    async def read(request):
        _, client = authenticate(request, "consume")
        after = request.query.get("after", "0")
        if not re.fullmatch(r"[0-9]{1,19}", after) or int(after) >= 2**63:
            raise web.HTTPBadRequest(text="Invalid inbox cursor")
        return web.json_response(
            {"events": store.read(client["inbox"], int(after))},
            headers={"Cache-Control": "no-store"},
        )

    async def ack(request):
        _, client = authenticate(request, "consume")
        data = await json_object(request)
        sequences = data.get("sequences")
        if (
            not isinstance(sequences, list)
            or not 1 <= len(sequences) <= MAX_BATCH
            or any(type(seq) is not int or not 0 < seq < 2**63 for seq in sequences)
        ):
            raise web.HTTPBadRequest(text="Invalid acknowledgment")
        store.ack(client["inbox"], sequences)
        return web.json_response({"ok": True})

    async def maintenance():
        while True:
            await asyncio.sleep(3600)
            try:
                store.prune()
            except sqlite3.Error:
                LOG.exception("Could not prune expired relay messages")

    async def lifecycle(app):
        store.prune()
        task = asyncio.create_task(maintenance())
        try:
            yield
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            store.db.close()

    app = web.Application(client_max_size=MAX_BODY)
    app.add_routes(
        [
            web.get("/health", health),
            web.post("/v1/events", publish),
            web.get("/v1/inbox", read),
            web.post("/v1/ack", ack),
        ]
    )
    app.cleanup_ctx.append(lifecycle)
    return app


def read_clients(path):
    try:
        clients = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}
    if not isinstance(clients, dict):
        raise ValueError("Expected a credential registry object")
    for name, client in clients.items():
        if (
            not valid(NAME, name)
            or not isinstance(client, dict)
            or not valid(NAME, client.get("inbox"))
            or not valid(TOKEN_HASH, client.get("key_hash"))
            or not isinstance(client.get("topics"), list)
            or not all(valid(NAME, topic) for topic in client["topics"])
            or type(client.get("consume")) is not bool
            or not isinstance(client.get("routes", {}), dict)
            or any(
                not valid(NAME, inbox)
                or not isinstance(topics, list)
                or not topics
                or any(
                    not valid(NAME, topic) or topic not in client["topics"]
                    for topic in topics
                )
                for inbox, topics in client.get("routes", {}).items()
            )
        ):
            raise ValueError("Invalid client entry")
    return clients


def write_clients(path, clients):
    # Preserve the runtime service's access when replacing the file as root.
    with tempfile.NamedTemporaryFile(
        dir=path.parent, mode="w", encoding="utf-8", delete=False
    ) as f:
        temporary = Path(f.name)
        json.dump(clients, f, indent=2)
        f.write("\n")
        f.flush()
        os.fsync(f.fileno())
    try:
        if path.exists() and hasattr(os, "chown"):
            owner = path.stat()
            os.chown(temporary, owner.st_uid, owner.st_gid)
            temporary.chmod(owner.st_mode & 0o777)
        temporary.replace(path)
    finally:
        temporary.unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--clients", type=Path, default=Path("/etc/astrbot-cloud-relay/clients.json")
    )
    commands = parser.add_subparsers(dest="command", required=True)
    serve = commands.add_parser("serve")
    serve.add_argument("--db", default="/var/lib/astrbot-cloud-relay/relay.sqlite")
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=8788)
    add = commands.add_parser("add-client", help="Issue a credential and print it once")
    add.add_argument("name")
    add.add_argument("inbox")
    add.add_argument("--topic", action="append", default=[])
    add.add_argument("--route", action="append", default=[], metavar="INBOX:TOPIC")
    add.add_argument("--consume", action="store_true")
    route = commands.add_parser("set-route", help="Grant a topic to a directed inbox")
    route.add_argument("name")
    route.add_argument("inbox")
    route.add_argument("topic")
    commands.add_parser("remove-client").add_argument("name")
    args = parser.parse_args()
    if args.command == "serve":
        web.run_app(
            create_app(args.db, args.clients),
            host=args.host,
            port=args.port,
            access_log=None,
        )
        return
    # This administrator CLI runs on the Linux relay host.
    import fcntl

    lock = args.clients.with_suffix(".lock")
    with lock.open("a", encoding="ascii") as f:
        fcntl.flock(f.fileno(), fcntl.LOCK_EX)
        clients = read_clients(args.clients)
        if args.command == "remove-client":
            if clients.pop(args.name, None) is None:
                parser.error("Unknown client")
            write_clients(args.clients, clients)
            return
        if args.command == "set-route":
            client = clients.get(args.name)
            if not client or not valid(NAME, args.inbox) or not valid(NAME, args.topic):
                parser.error("Provide an existing client and valid inbox and topic")
            routes = client.setdefault("routes", {})
            routes[args.inbox] = sorted({*routes.get(args.inbox, []), args.topic})
            client["topics"] = sorted({*client["topics"], args.topic})
            write_clients(args.clients, clients)
            return
        routes = {}
        for item in args.route:
            inbox, _, topic = item.partition(":")
            if not valid(NAME, inbox) or not valid(NAME, topic):
                parser.error("Routes must use INBOX:TOPIC")
            routes.setdefault(inbox, set()).add(topic)
        if (
            args.name in clients
            or not valid(NAME, args.name)
            or not valid(NAME, args.inbox)
            or not all(valid(NAME, item) for item in args.topic)
            or not (args.topic or routes or args.consume)
        ):
            parser.error("Provide a new client name, inbox and at least one permission")
        token = secrets.token_urlsafe(32)
        clients[args.name] = {
            "key_hash": digest(token),
            "inbox": args.inbox,
            "topics": sorted(set(args.topic).union(*routes.values())),
            "consume": args.consume,
            "routes": {inbox: sorted(topics) for inbox, topics in routes.items()},
        }
        write_clients(args.clients, clients)
    print(token)


if __name__ == "__main__":
    main()
