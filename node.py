"""One node: causal chat, replicated key-value store and Chandy-Lamport snapshots."""
import http.client
import json
import os
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote

NODE_ID = os.environ["NODE_ID"]                 # e.g. "node-a"
PEERS = {p.split(":")[0]: p for p in os.environ["PEERS"].split(",")}     # {"node-b": "node-b:8000", ...}

# One lock protects everything below. It is never held during network calls.
lock = threading.Condition()

# ---------------------------------------------------------------- channels between nodes
# Every pair of nodes has a FIFO channel. A message stays in the outbox until the peer confirms it, so nothing
# is lost. It has a sequence number, so the receiver can ignore a repeated one. Together: exactly once, in order.
outbox = {p: [] for p in PEERS}                 # messages that the peer has not confirmed yet
next_seq = {p: 1 for p in PEERS}                # number of the next message to this peer
last_seq = {p: 0 for p in PEERS}                # number of the last message handled from this peer


def send(peer, message):
    """Put a message into the channel. Call with the lock held."""
    outbox[peer].append({**message, "seq": next_seq[peer]})
    next_seq[peer] += 1
    lock.notify_all()


def broadcast(message):
    for peer in PEERS:
        send(peer, message)


def sender(peer):
    """Background thread, one per peer: deliver the outbox, repeat until the peer confirms."""
    while True:
        with lock:
            lock.wait_for(lambda: outbox[peer])
            batch = outbox[peer][:100]
        try:
            conn = http.client.HTTPConnection(PEERS[peer], timeout=1)    # a cut connection hangs, so give up after 1 s
            try:
                conn.request("POST", "/internal", json.dumps({"from": NODE_ID, "messages": batch}))
                confirmed = conn.getresponse().status == 200
            finally:
                conn.close()
        except (OSError, http.client.HTTPException):
            confirmed = False
        if confirmed:
            with lock:
                del outbox[peer][:len(batch)]
        else:
            time.sleep(0.2)


def receive(peer, messages):
    """Handle a batch from a peer. Call with the lock held."""
    for m in messages:
        if m["seq"] <= last_seq[peer]:
            continue                            # duplicate: our confirmation got lost
        last_seq[peer] = m["seq"]
        HANDLERS[m["type"]](peer, m)


# ---------------------------------------------------------------- Parts 1-3: chat
log = []                                        # messages that this node shows
waiting = []                                    # messages that arrived before something they depend on
lamport = 0
vc = {}                                         # vector clock, counts sending and receiving
shown = {}                                      # how many messages from each node are in the log


def show(message):
    log.append({k: message[k] for k in ("text", "from", "lamport", "vc")})
    shown[message["from"]] = shown.get(message["from"], 0) + 1


def say(text):
    global lamport
    lamport += 1
    vc[NODE_ID] = vc.get(NODE_ID, 0) + 1
    message = {"type": "chat", "text": text, "from": NODE_ID, "lamport": lamport,
               "vc": dict(vc), "seen": dict(shown)}         # copies: the originals keep changing
    show(message)
    broadcast(message)


def ready(message):
    """Do we have everything that the sender had when it wrote this message?"""
    return all(shown.get(n, 0) >= count for n, count in message["seen"].items())


def on_chat(peer, message):
    global lamport
    waiting.append(message)
    while True:
        m = next((m for m in waiting if ready(m)), None)
        if m is None:
            return
        waiting.remove(m)
        # The message counts as received now, not when it arrived.
        lamport = max(lamport, m["lamport"]) + 1
        for n, count in m["vc"].items():
            vc[n] = max(vc.get(n, 0), count)
        vc[NODE_ID] = vc.get(NODE_ID, 0) + 1
        show(m)                                 # may unblock other waiting messages, so check again


# ---------------------------------------------------------------- Part 4: key-value store
store = {}                                      # key -> list of concurrent versions {"value", "vc"}
used = {}                                       # key -> last own counter used for this key


def covers(x, y):
    """Clock x is equal to y or after it."""
    return all(x.get(n, 0) >= count for n, count in y.items())


def add_version(key, version):
    versions = store.setdefault(key, [])
    if any(covers(v["vc"], version["vc"]) for v in versions):
        return                                  # we already have this version or a newer one
    store[key] = [v for v in versions if not covers(version["vc"], v["vc"])] + [version]


def put(key, value, context):
    used[key] = max(used.get(key, 0), context.get(NODE_ID, 0)) + 1
    version = {"value": value, "vc": {**context, NODE_ID: used[key]}}
    add_version(key, version)
    broadcast({"type": "kv", "key": key, "version": version})


def on_kv(peer, message):
    add_version(message["key"], message["version"])


# ---------------------------------------------------------------- Part 6: bank and snapshot
balance = 1000
snapshots = {}                                  # id -> {"balance", "in_flight", "open": peers whose marker is missing}


def transfer(to, amount):
    global balance
    balance -= amount
    send(to, {"type": "money", "amount": amount})


def on_money(peer, message):
    global balance
    balance += message["amount"]
    for s in snapshots.values():
        if peer in s["open"]:                   # sent before the peer's snapshot, received after ours
            s["in_flight"][peer].append(message["amount"])


def start_snapshot(sid):
    """Record the own balance and send markers. Both under one lock, so no transfer gets in between."""
    snapshots[sid] = {"balance": balance, "in_flight": {p: [] for p in PEERS}, "open": set(PEERS)}
    broadcast({"type": "marker", "id": sid})


def on_marker(peer, message):
    if message["id"] not in snapshots:
        start_snapshot(message["id"])
    snapshots[message["id"]]["open"].discard(peer)          # this channel is recorded completely


HANDLERS = {"chat": on_chat, "kv": on_kv, "money": on_money, "marker": on_marker}


# ---------------------------------------------------------------- HTTP
class Handler(BaseHTTPRequestHandler):
    timeout = 10                                # do not keep threads of dead connections forever

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")

    def do_GET(self):
        status, answer = 200, None
        with lock:                              # copy under the lock, send without it
            if self.path == "/health":
                answer = {"node": NODE_ID}
            elif self.path == "/log":
                answer = {"messages": list(log)}
            elif self.path.startswith("/kv/"):
                answer = {"versions": list(store.get(unquote(self.path[4:]), []))}
            elif self.path == "/balance":
                answer = {"balance": balance}
            elif self.path.startswith("/snapshot/") and self.path[10:] in snapshots:
                s = snapshots[self.path[10:]]
                answer = {"done": not s["open"], "balance": s["balance"],
                          "in_flight": {p: list(x) for p, x in s["in_flight"].items()}}
            else:
                status, answer = 404, {"error": "not found"}
        self.reply(status, answer)

    def do_POST(self):
        body = self.body()
        status, answer = 200, {"ok": True}
        with lock:
            if self.path == "/internal":
                receive(body["from"], body["messages"])
            elif self.path == "/say":
                say(body["text"])
            elif self.path == "/transfer":
                if body["to"] not in PEERS or body["amount"] <= 0:
                    status, answer = 400, {"error": "unknown node or bad amount"}
                elif body["amount"] > balance:
                    status, answer = 409, {"error": "not enough money"}
                else:
                    transfer(body["to"], body["amount"])
            elif self.path == "/snapshot":
                answer = {"id": uuid.uuid4().hex}
                start_snapshot(answer["id"])
            else:
                status, answer = 404, {"error": "not found"}
        self.reply(status, answer)

    def do_PUT(self):
        body = self.body()
        if not self.path.startswith("/kv/"):
            return self.reply(404, {"error": "not found"})
        with lock:
            put(unquote(self.path[4:]), body["value"], body.get("context") or {})
        self.reply(200, {"ok": True})

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    for p in PEERS:
        threading.Thread(target=sender, args=(p,), daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()