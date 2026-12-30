
"""Distributed node implementing Parts 1-6."""

import json
import os
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote
from urllib.request import Request, urlopen

NODE_ID = os.environ["NODE_ID"]
PEERS = os.environ["PEERS"].split(",") if os.environ["PEERS"] else []

NODES = sorted({NODE_ID} | {peer.split(":")[0] for peer in PEERS})

# Logical clocks
clock = 0
vector_clock = {node: 0 for node in NODES}

# Message storage
messages = []
received_ids = set()
pending_messages = []

# Replicated key-value store
store = {}
store_clock = 0

# Chandy-Lamport snapshot state
balance = 1000
snapshots = {}
received_event_ids = set()

lock = threading.RLock()

# Network queues
queues = {peer: [] for peer in PEERS}
store_queues = {peer: [] for peer in PEERS}
snapshot_queues = {peer: [] for peer in PEERS}


def get_seen_counts():
    counts = {node: 0 for node in NODES}
    for message in messages:
        sender = message["from"]
        counts[sender] = counts.get(sender, 0) + 1
    return counts


def can_deliver(message):
    seen = message.get("seen", {})
    local_counts = get_seen_counts()

    for node, count in seen.items():
        if local_counts.get(node, 0) < count:
            return False

    return True


def record_received(message):
    global clock

    clock = max(clock, message["lamport"]) + 1
    remote_vc = message["vc"]

    for node in vector_clock:
        vector_clock[node] = max(
            vector_clock[node],
            remote_vc.get(node, 0),
        )

    vector_clock[NODE_ID] += 1

    messages.append({
        "id": message["id"],
        "text": message["text"],
        "from": message["from"],
        "lamport": message["lamport"],
        "vc": dict(remote_vc),
        "seen": dict(message["seen"]),
    })


def process_pending():
    while True:
        delivered = False

        for message in list(pending_messages):
            if can_deliver(message):
                record_received(message)
                pending_messages.remove(message)
                delivered = True
                break

        if not delivered:
            break


def dominates(first, second):
    nodes = set(first) | set(second)

    greater_or_equal = all(
        first.get(node, 0) >= second.get(node, 0)
        for node in nodes
    )

    strictly_greater = any(
        first.get(node, 0) > second.get(node, 0)
        for node in nodes
    )

    return greater_or_equal and strictly_greater


def apply_version(key, version):
    versions = store.setdefault(key, [])

    for existing in versions:
        if existing["id"] == version["id"]:
            return

    incoming_vc = version["vc"]

    for existing in versions:
        if dominates(existing["vc"], incoming_vc):
            return
        if existing["vc"] == incoming_vc:
            return

    versions[:] = [
        existing
        for existing in versions
        if not dominates(incoming_vc, existing["vc"])
    ]

    versions.append({
        "id": version["id"],
        "value": version["value"],
        "vc": dict(incoming_vc),
    })


def send_request(peer, path, item):
    data = json.dumps(item).encode()
    request = Request(
        f"http://{peer}{path}",
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )

    with urlopen(request, timeout=1) as response:
        return response.status == 200


def deliver_messages(peer):
    while True:
        with lock:
            message = queues[peer][0] if queues[peer] else None

        if message is None:
            time.sleep(0.1)
            continue

        try:
            if send_request(peer, "/receive", message):
                with lock:
                    queues[peer] = [
                        item for item in queues[peer]
                        if item["id"] != message["id"]
                    ]
        except Exception:
            time.sleep(0.3)


def deliver_store(peer):
    while True:
        with lock:
            item = store_queues[peer][0] if store_queues[peer] else None

        if item is None:
            time.sleep(0.1)
            continue

        try:
            if send_request(peer, "/kv-receive", item):
                version_id = item["version"]["id"]
                with lock:
                    store_queues[peer] = [
                        queued for queued in store_queues[peer]
                        if queued["version"]["id"] != version_id
                    ]
        except Exception:
            time.sleep(0.3)


def deliver_snapshot_events(peer):
    """Transfers and markers share one FIFO queue per destination."""
    while True:
        with lock:
            item = (
                snapshot_queues[peer][0]
                if snapshot_queues[peer]
                else None
            )

        if item is None:
            time.sleep(0.05)
            continue

        try:
            if send_request(peer, "/snapshot-event", item):
                with lock:
                    snapshot_queues[peer] = [
                        queued for queued in snapshot_queues[peer]
                        if queued["id"] != item["id"]
                    ]
        except Exception:
            time.sleep(0.2)


def enqueue_snapshot_event(peer, event):
    snapshot_queues[peer].append(event)


def start_snapshot(snapshot_id, first_sender=None):
    """Record local state and begin recording incoming channels."""
    snapshots[snapshot_id] = {
        "balance": balance,
        "in_flight": {
            peer.split(":")[0]: []
            for peer in PEERS
        },
        "recording": {
            peer.split(":")[0]
            for peer in PEERS
        },
        "markers": set(),
        "done": False,
    }

    if first_sender is not None:
        snapshots[snapshot_id]["recording"].discard(first_sender)
        snapshots[snapshot_id]["markers"].add(first_sender)

    for peer in PEERS:
        target = peer.split(":")[0]
        marker = {
            "id": str(uuid.uuid4()),
            "type": "marker",
            "snapshot_id": snapshot_id,
            "from": NODE_ID,
        }
        enqueue_snapshot_event(peer, marker)

    update_snapshot_completion(snapshot_id)


def update_snapshot_completion(snapshot_id):
    state = snapshots[snapshot_id]
    state["done"] = len(state["markers"]) == len(PEERS)


def receive_marker(event):
    snapshot_id = event["snapshot_id"]
    sender = event["from"]

    if sender not in NODES or sender == NODE_ID:
        return

    if snapshot_id not in snapshots:
        # First marker: record local state and forward markers.
        start_snapshot(snapshot_id, first_sender=sender)
        return

    state = snapshots[snapshot_id]

    if sender in state["recording"]:
        state["recording"].remove(sender)
        state["markers"].add(sender)

    update_snapshot_completion(snapshot_id)


def receive_transfer(event):
    global balance

    sender = event["from"]
    amount = event["amount"]

    # Record this transfer in every active snapshot that is still
    # recording the incoming channel from this sender.
    for state in snapshots.values():
        if sender in state["recording"]:
            state["in_flight"][sender].append(amount)

    balance += amount


# Start background delivery workers.
for peer in PEERS:
    threading.Thread(
        target=deliver_messages,
        args=(peer,),
        daemon=True,
    ).start()

    threading.Thread(
        target=deliver_store,
        args=(peer,),
        daemon=True,
    ).start()

    threading.Thread(
        target=deliver_snapshot_events,
        args=(peer,),
        daemon=True,
    ).start()


class Handler(BaseHTTPRequestHandler):

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        length = int(self.headers.get("Content-Length", 0))
        return json.loads(self.rfile.read(length) or b"{}")

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})

        if self.path == "/log":
            with lock:
                result = list(messages)
            return self.reply(200, {"messages": result})

        if self.path == "/balance":
            with lock:
                result = balance
            return self.reply(200, {"balance": result})

        if self.path.startswith("/snapshot/"):
            snapshot_id = unquote(self.path[len("/snapshot/"):])

            with lock:
                state = snapshots.get(snapshot_id)

                if state is None:
                    return self.reply(404, {"error": "snapshot not found"})

                result = {
                    "done": state["done"],
                    "balance": state["balance"],
                    "in_flight": {
                        peer: list(amounts)
                        for peer, amounts in state["in_flight"].items()
                    },
                }

            return self.reply(200, result)

        if self.path.startswith("/kv/"):
            key = unquote(self.path[len("/kv/"):])

            with lock:
                versions = [
                    {
                        "id": version["id"],
                        "value": version["value"],
                        "vc": dict(version["vc"]),
                    }
                    for version in store.get(key, [])
                ]

            return self.reply(200, {"versions": versions})

        return self.reply(404, {"error": "not found"})

    def do_POST(self):
        global clock, store_clock, balance

        if self.path == "/say":
            data = self.body()
            text = data.get("text")

            if not isinstance(text, str):
                return self.reply(400, {"error": "text must be a string"})

            with lock:
                clock += 1
                vector_clock[NODE_ID] += 1

                message = {
                    "id": str(uuid.uuid4()),
                    "text": text,
                    "from": NODE_ID,
                    "lamport": clock,
                    "vc": dict(vector_clock),
                    "seen": get_seen_counts(),
                }

                messages.append(message)
                received_ids.add(message["id"])

                for peer in PEERS:
                    queues[peer].append(message)

            return self.reply(200, {"ok": True})

        if self.path == "/receive":
            data = self.body()

            message_id = data.get("id")
            text = data.get("text")
            sender = data.get("from")
            remote_clock = data.get("lamport")
            remote_vc = data.get("vc")
            remote_seen = data.get("seen")

            if (
                not message_id
                or not isinstance(text, str)
                or not isinstance(sender, str)
                or not isinstance(remote_clock, int)
                or isinstance(remote_clock, bool)
                or not isinstance(remote_vc, dict)
                or not isinstance(remote_seen, dict)
                or not all(
                    isinstance(key, str)
                    and isinstance(value, int)
                    and not isinstance(value, bool)
                    and value >= 0
                    for key, value in remote_vc.items()
                )
                or not all(
                    isinstance(key, str)
                    and isinstance(value, int)
                    and not isinstance(value, bool)
                    and value >= 0
                    for key, value in remote_seen.items()
                )
            ):
                return self.reply(400, {"error": "invalid message"})

            message = {
                "id": message_id,
                "text": text,
                "from": sender,
                "lamport": remote_clock,
                "vc": dict(remote_vc),
                "seen": dict(remote_seen),
            }

            with lock:
                if message_id in received_ids:
                    return self.reply(200, {"ok": True, "duplicate": True})

                received_ids.add(message_id)

                if can_deliver(message):
                    record_received(message)
                    process_pending()
                else:
                    pending_messages.append(message)

            return self.reply(200, {"ok": True})

        if self.path == "/kv-receive":
            data = self.body()
            key = data.get("key")
            version = data.get("version")

            if (
                not isinstance(key, str)
                or not key
                or not isinstance(version, dict)
                or not isinstance(version.get("id"), str)
                or not isinstance(version.get("value"), str)
                or not isinstance(version.get("vc"), dict)
                or not all(
                    isinstance(node, str)
                    and isinstance(count, int)
                    and not isinstance(count, bool)
                    and count >= 0
                    for node, count in version["vc"].items()
                )
            ):
                return self.reply(400, {"error": "invalid replicated version"})

            with lock:
                apply_version(key, version)

            return self.reply(200, {"ok": True})

        if self.path == "/snapshot":
            with lock:
                snapshot_id = str(uuid.uuid4())
                start_snapshot(snapshot_id)

            return self.reply(200, {"id": snapshot_id})

        if self.path == "/transfer":
            data = self.body()
            target = data.get("to")
            amount = data.get("amount")

            if (
                not isinstance(target, str)
                or not isinstance(amount, int)
                or isinstance(amount, bool)
                or amount <= 0
            ):
                return self.reply(400, {"error": "invalid transfer"})

            peer = next(
                (
                    item for item in PEERS
                    if item.split(":")[0] == target
                ),
                None,
            )

            if peer is None:
                return self.reply(400, {"error": "unknown destination"})

            with lock:
                balance -= amount

                event = {
                    "id": str(uuid.uuid4()),
                    "type": "transfer",
                    "from": NODE_ID,
                    "to": target,
                    "amount": amount,
                }

                enqueue_snapshot_event(peer, event)

            return self.reply(200, {"ok": True})

        if self.path == "/snapshot-event":
            event = self.body()

            event_id = event.get("id")
            event_type = event.get("type")
            sender = event.get("from")

            if (
                not isinstance(event_id, str)
                or not isinstance(sender, str)
                or sender not in NODES
                or sender == NODE_ID
                or event_type not in ("transfer", "marker")
            ):
                return self.reply(400, {"error": "invalid snapshot event"})

            with lock:
                if event_id in received_event_ids:
                    return self.reply(200, {"ok": True, "duplicate": True})

                if event_type == "transfer":
                    amount = event.get("amount")
                    if (
                        not isinstance(amount, int)
                        or isinstance(amount, bool)
                        or amount <= 0
                        or event.get("to") != NODE_ID
                    ):
                        return self.reply(400, {"error": "invalid transfer event"})

                    received_event_ids.add(event_id)
                    receive_transfer(event)

                else:
                    snapshot_id = event.get("snapshot_id")
                    if not isinstance(snapshot_id, str):
                        return self.reply(400, {"error": "invalid marker"})

                    received_event_ids.add(event_id)
                    receive_marker(event)

            return self.reply(200, {"ok": True})

        return self.reply(404, {"error": "not found"})

    def do_PUT(self):
        global store_clock

        if self.path.startswith("/kv/"):
            key = unquote(self.path[len("/kv/"):])

            if not key:
                return self.reply(400, {"error": "key is required"})

            data = self.body()
            value = data.get("value")
            context = data.get("context", {})

            if (
                not isinstance(value, str)
                or not isinstance(context, dict)
                or not all(
                    isinstance(node, str)
                    and isinstance(count, int)
                    and not isinstance(count, bool)
                    and count >= 0
                    for node, count in context.items()
                )
            ):
                return self.reply(400, {"error": "invalid value or context"})

            with lock:
                store_clock = max(
                    store_clock,
                    context.get(NODE_ID, 0),
                ) + 1

                version_vc = {
                    node: context.get(node, 0)
                    for node in NODES
                }
                version_vc[NODE_ID] = store_clock

                version = {
                    "id": str(uuid.uuid4()),
                    "value": value,
                    "vc": version_vc,
                }

                apply_version(key, version)

                replication = {
                    "key": key,
                    "version": version,
                }

                for peer in PEERS:
                    store_queues[peer].append(replication)

            return self.reply(200, {"ok": True})

        return self.reply(404, {"error": "not found"})

    def log_message(self, *args):
        pass


ThreadingHTTPServer(
    ("0.0.0.0", 8000),
    Handler,
).serve_forever()

