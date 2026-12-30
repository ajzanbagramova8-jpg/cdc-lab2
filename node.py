"""One node: chat with Lamport/vector clocks and causal order, replicated KV store, Chandy-Lamport snapshot."""
import json
import os
import threading
import time
import uuid
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]                                   # e.g. "node-a"
ADDRESS = {p.split(":")[0]: p for p in os.environ["PEERS"].split(",")}
PEERS = list(ADDRESS)                                             # e.g. ["node-b", "node-c"]

# One lock protects all state below. No network I/O happens while it is held.
lock = threading.Condition()

lamport = 0
vc = {}                 # vector clock of this node (chat events only)
log = []                # delivered chat messages, in delivery order
seen = {}               # node -> how many of its messages are in our log
waiting = []            # chat messages that arrived before something they depend on

store = {}              # key -> list of concurrent versions {"value", "vc"}
writes = {}             # key -> last counter this node used for that key

balance = 1000
snapshots = {}          # id -> {"balance", "in_flight", "recording"}

outbox = {p: [] for p in PEERS}     # messages not yet acknowledged by the peer, oldest first
sent = {p: 0 for p in PEERS}        # last sequence number given to a message for this peer
received = {p: 0 for p in PEERS}    # last sequence number processed from this peer


# --- channels: reliable, FIFO, exactly once ---------------------------------

def send(peer, kind, data):
    """Queue a message for one peer. Caller holds the lock."""
    sent[peer] += 1
    outbox[peer].append({"seq": sent[peer], "kind": kind, "data": data})
    lock.notify_all()


def broadcast(kind, data):
    for peer in PEERS:
        send(peer, kind, data)


def sender(peer):
    """One thread per peer: resend the oldest messages until the peer acknowledges them."""
    while True:
        with lock:
            while not outbox[peer]:
                lock.wait()
            batch = outbox[peer][:100]
        conn = HTTPConnection(ADDRESS[peer], timeout=1)
        try:
            body = json.dumps({"from": NODE_ID, "messages": batch})
            conn.request("POST", "/internal", body, {"Content-Type": "application/json"})
            ok = conn.getresponse().status == 200
        except (OSError, HTTPException):
            ok = False
        finally:
            conn.close()
        if ok:
            with lock:
                del outbox[peer][:len(batch)]
        else:
            time.sleep(0.2)


def receive(peer, messages):
    """Process a batch from a peer. Caller holds the lock."""
    for m in messages:
        if m["seq"] <= received[peer]:
            continue                    # duplicate: our acknowledgement was lost
        received[peer] = m["seq"]
        HANDLERS[m["kind"]](peer, m["data"])


# --- chat: Lamport clock, vector clock, causal order -------------------------

def show(message):
    log.append({k: message[k] for k in ("text", "from", "lamport", "vc")})
    seen[message["from"]] = seen.get(message["from"], 0) + 1


def say(text):
    global lamport
    lamport += 1
    vc[NODE_ID] = vc.get(NODE_ID, 0) + 1
    message = {"text": text, "from": NODE_ID, "lamport": lamport, "vc": dict(vc), "seen": dict(seen)}
    show(message)
    broadcast("chat", message)


def ready(message):
    return all(seen.get(node, 0) >= count for node, count in message["seen"].items())


def on_chat(peer, message):
    global lamport
    waiting.append(message)
    while True:
        message = next((m for m in waiting if ready(m)), None)
        if message is None:
            return
        waiting.remove(message)
        # the message counts as received only now, when it is shown
        lamport = max(lamport, message["lamport"]) + 1
        for node, count in message["vc"].items():
            vc[node] = max(vc.get(node, 0), count)
        vc[NODE_ID] = vc.get(NODE_ID, 0) + 1
        show(message)


# --- replicated store --------------------------------------------------------

def covers(x, y):
    """True if clock x is equal to or after clock y."""
    return all(x.get(node, 0) >= count for node, count in y.items())


def add_version(key, new):
    versions = store.get(key, [])
    if any(covers(v["vc"], new["vc"]) for v in versions):
        return                          # we already have this version or a newer one
    store[key] = [v for v in versions if not covers(new["vc"], v["vc"])] + [new]


def put(key, value, context):
    writes[key] = max(writes.get(key, 0), context.get(NODE_ID, 0)) + 1
    version = {"value": value, "vc": {**context, NODE_ID: writes[key]}}
    add_version(key, version)
    broadcast("kv", {"key": key, "version": version})


def on_kv(peer, data):
    add_version(data["key"], data["version"])


# --- bank account and Chandy-Lamport snapshot --------------------------------

def transfer(to, amount):
    global balance
    balance -= amount
    send(to, "money", amount)


def on_money(peer, amount):
    global balance
    balance += amount
    for s in snapshots.values():
        if peer in s["recording"]:
            s["in_flight"][peer].append(amount)     # sent before the cut, arrived after it


def record(sid):
    """Record our own state and send markers. Atomic, because the caller holds the lock."""
    snapshots[sid] = {"balance": balance, "in_flight": {p: [] for p in PEERS}, "recording": set(PEERS)}
    broadcast("marker", sid)


def on_marker(peer, sid):
    if sid not in snapshots:
        record(sid)
    snapshots[sid]["recording"].discard(peer)       # everything from this channel is recorded


HANDLERS = {"chat": on_chat, "kv": on_kv, "money": on_money, "marker": on_marker}


# --- HTTP ---------------------------------------------------------------------

class Handler(BaseHTTPRequestHandler):
    timeout = 5             # do not keep a thread forever if the network is cut mid-request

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
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})
        status, answer = 200, None
        with lock:
            if self.path == "/log":
                answer = {"messages": list(log)}
            elif self.path == "/balance":
                answer = {"balance": balance}
            elif self.path.startswith("/kv/"):
                answer = {"versions": list(store.get(self.path[4:], []))}
            elif self.path.startswith("/snapshot/") and self.path[10:] in snapshots:
                s = snapshots[self.path[10:]]
                answer = {"done": not s["recording"], "balance": s["balance"],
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
                to, amount = body.get("to"), body.get("amount")
                if to in PEERS and type(amount) is int and 0 < amount <= balance:
                    transfer(to, amount)
                else:
                    status, answer = 400, {"error": "bad transfer"}
            elif self.path == "/snapshot":
                sid = uuid.uuid4().hex
                record(sid)
                answer = {"id": sid}
            else:
                status, answer = 404, {"error": "not found"}
        self.reply(status, answer)

    def do_PUT(self):
        if not self.path.startswith("/kv/"):
            return self.reply(404, {"error": "not found"})
        body = self.body()
        with lock:
            put(self.path[4:], body["value"], body.get("context") or {})
        self.reply(200, {"ok": True})

    def log_message(self, *args):
        pass


class Server(ThreadingHTTPServer):
    request_queue_size = 128


for peer in PEERS:
    threading.Thread(target=sender, args=(peer,), daemon=True).start()
Server(("0.0.0.0", int(os.environ.get("PORT", 8000))), Handler).serve_forever()
