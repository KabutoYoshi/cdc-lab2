
"""One node implementing Part 1: chat with Lamport clocks."""

import json
import os
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.request import Request, urlopen

NODE_ID = os.environ["NODE_ID"]
PEERS = os.environ["PEERS"].split(",") if os.environ["PEERS"] else []

clock = 0
messages = []
received_ids = set()

lock = threading.Lock()

# Each peer has its own delivery queue.
queues = {peer: [] for peer in PEERS}


def deliver_messages(peer):
    """Retry sending messages until the peer receives them."""
    while True:
        with lock:
            queue = queues[peer]
            message = queue[0] if queue else None

        if message is None:
            time.sleep(0.1)
            continue

        try:
            data = json.dumps(message).encode()
            request = Request(
                f"http://{peer}/receive",
                data=data,
                headers={"Content-Type": "application/json"},
                method="POST",
            )

            with urlopen(request, timeout=1) as response:
                if response.status == 200:
                    with lock:
                        queues[peer] = [
                            item for item in queues[peer]
                            if item["id"] != message["id"]
                        ]

        except Exception:
            # The peer may be temporarily unreachable.
            # Keep the message and retry later.
            time.sleep(0.3)


# Start one background delivery worker for every peer.
for peer in PEERS:
    threading.Thread(
        target=deliver_messages,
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

        return self.reply(404, {"error": "not found"})

    def do_POST(self):
        global clock

        if self.path == "/say":
            data = self.body()
            text = data.get("text")

            if not isinstance(text, str):
                return self.reply(400, {"error": "text must be a string"})

            with lock:
                # Sending is one Lamport clock event.
                clock += 1

                message = {
                    "id": str(uuid.uuid4()),
                    "text": text,
                    "from": NODE_ID,
                    "lamport": clock,
                }

                # Show the message immediately on this node.
                messages.append(message)
                received_ids.add(message["id"])

                # Add it to every peer's delivery queue.
                for peer in PEERS:
                    queues[peer].append(message)

            return self.reply(200, {"ok": True})

        if self.path == "/receive":
            data = self.body()

            message_id = data.get("id")
            text = data.get("text")
            sender = data.get("from")
            remote_clock = data.get("lamport")

            if (
                not message_id
                or not isinstance(text, str)
                or not isinstance(sender, str)
                or not isinstance(remote_clock, int)
            ):
                return self.reply(400, {"error": "invalid message"})

            with lock:
                # A duplicate is ignored and does not change the clock.
                if message_id in received_ids:
                    return self.reply(200, {"ok": True, "duplicate": True})

                # Receiving is one Lamport clock event.
                clock = max(clock, remote_clock) + 1

                received_ids.add(message_id)

                # Keep the original Lamport timestamp.
                messages.append({
                    "id": message_id,
                    "text": text,
                    "from": sender,
                    "lamport": remote_clock,
                })

            return self.reply(200, {"ok": True})

        return self.reply(404, {"error": "not found"})

    def log_message(self, *args):
        pass


ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()

