"""What removeWorker does with a dynamic Worker's Durable Objects and alarms in a cluster.

Two real workerd nodes share a file:// bucket and a workerRouter, and the admin channel
(`admin-cli`) adds and removes a Worker with a Durable Object class on each: an open WebSocket
closes with 1001 and the peer serves the object at once; the same uniqueKey can be added again on
the same node at once, once the removed namespace handed off; and the namespace's alarms fire
where the Worker is added next, on the same node or another. Also, an add waiting for a handoff
gives up at the removal's stop deadline instead of holding the admin channel.
"""

import base64
import errno
import json
import os
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request

WORKERD_BINARY, ADMIN_CLI = sys.argv[1:3]
del sys.argv[1:3]

CONFIG = """
using Workerd = import "/workerd/workerd.capnp";

const config :Workerd.Config = (
  services = [
    ( name = "local", disk = ( writable = true ) ),
    ( name = "ingress",
      workerRouter = ( header = "X-Worker-Route", servicePrefix = "tenant/" )
    ),
  ],
  sockets = [
    ( name = "http", address = "*:0", http = (), service = "ingress" ),
  ],
  cluster = (
    bucket = "file://{bucket}",
    address = "127.0.0.1:0",
    key = "test-cluster-shared-secret-of-32-bytes",
    stopTimeoutMs = {stop_timeout_ms},
    unsafeTimeDivisor = 4,
  ),
);
"""

DO_WORKER = """
export class Counter {
  constructor(state) { this.state = state; }
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/ws") {
      const pair = new WebSocketPair();
      const [client, server] = Object.values(pair);
      server.accept();
      server.addEventListener("message", (e) => server.send(e.data));
      return new Response(null, { status: 101, webSocket: client });
    }
    if (url.pathname === "/hold") {
      await scheduler.wait(Number(url.searchParams.get("ms") ?? 2000));
    }
    if (url.pathname === "/sleep-write") {
      await scheduler.wait(Number(url.searchParams.get("ms") ?? 1000));
    }
    if (url.pathname === "/set-alarm") {
      await this.state.storage.setAlarm(Date.now() + Number(url.searchParams.get("ms") ?? 1500));
      return new Response("set");
    }
    if (url.pathname === "/status") {
      const count = (await this.state.storage.get("count")) ?? 0;
      const fired = (await this.state.storage.get("fired")) ?? 0;
      return Response.json({ count, fired });
    }
    const count = ((await this.state.storage.get("count")) ?? 0) + 1;
    await this.state.storage.put("count", count);
    return new Response(String(count));
  }
  async alarm() {
    const fired = ((await this.state.storage.get("fired")) ?? 0) + 1;
    await this.state.storage.put("fired", fired);
  }
}
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/slow") {
      await scheduler.wait(Number(url.searchParams.get("ms") ?? 4000));
      return new Response("slow");
    }
    return env.COUNTER.get(env.COUNTER.idFromName("one")).fetch(request);
  }
};
"""


def free_port():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def request(port, route, path="/", timeout=15):
    url = f"http://127.0.0.1:{port}{path}"
    outgoing = urllib.request.Request(url, headers={"X-Worker-Route": route})
    try:
        with urllib.request.urlopen(outgoing, timeout=timeout) as res:
            return res.status, res.read().decode()
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode()


def echo(port, route, path, timeout=15):
    status, body = request(port, route, path, timeout)
    return status, body


def ws_connect(port, route):
    sock = socket.create_connection(("127.0.0.1", port), timeout=5)
    key = base64.b64encode(os.urandom(16)).decode()
    sock.sendall(
        (
            f"GET /ws HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nX-Worker-Route: {route}\r\n"
            f"Connection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Key: {key}\r\n"
            "Sec-WebSocket-Version: 13\r\n\r\n"
        ).encode()
    )
    buf = b""
    while b"\r\n\r\n" not in buf:
        chunk = sock.recv(4096)
        if not chunk:
            raise AssertionError(f"WebSocket closed during handshake: {buf!r}")
        buf += chunk
    head, rest = buf.split(b"\r\n\r\n", 1)
    if b" 101 " not in head.split(b"\r\n")[0]:
        raise AssertionError(f"WebSocket handshake failed: {head!r}")
    return sock, rest


def ws_read_close(sock, rest):
    """The (code, reason) of the close frame, echoing it back; None on EOF."""
    buf = rest
    while True:
        while len(buf) < 2:
            chunk = sock.recv(4096)
            if not chunk:
                return None
            buf += chunk
        opcode = buf[0] & 0x0F
        length = buf[1] & 0x7F
        offset = 2
        if length == 126:
            while len(buf) < 4:
                buf += sock.recv(4096)
            length = struct.unpack(">H", buf[2:4])[0]
            offset = 4
        elif length == 127:
            while len(buf) < 10:
                buf += sock.recv(4096)
            length = struct.unpack(">Q", buf[2:10])[0]
            offset = 10
        while len(buf) < offset + length:
            chunk = sock.recv(4096)
            if not chunk:
                return None
            buf += chunk
        payload = buf[offset : offset + length]
        buf = buf[offset + length :]
        if opcode == 8:
            if len(payload) >= 2:
                code = struct.unpack(">H", payload[:2])[0]
                try:
                    sock.sendall(b"\x88\x02" + struct.pack(">H", code))
                    time.sleep(0.1)
                except OSError:
                    pass
                return code, payload[2:].decode(errors="replace")
            return 1005, ""


class Node:
    def __init__(self, root, name, bucket, stop_timeout_ms):
        self.name = name
        self.port = free_port()
        self.address = f"127.0.0.1:{free_port()}"
        self.disk = os.path.join(root, name)
        os.makedirs(self.disk)
        config = os.path.join(root, f"{name}.wd-test")
        with open(config, "w") as f:
            f.write(CONFIG.format(bucket=bucket, stop_timeout_ms=stop_timeout_ms))
        self.stderr = open(os.path.join(root, f"{name}.stderr"), "w")
        ours, theirs = socket.socketpair()
        self.admin = subprocess.Popen(
            [ADMIN_CLI, str(ours.fileno())],
            pass_fds=(ours.fileno(),),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
        )
        ours.close()
        self.process = subprocess.Popen(
            [
                WORKERD_BINARY,
                "serve",
                config,
                "config",
                "--experimental",
                f"--socket-addr=http=127.0.0.1:{self.port}",
                f"--cluster-addr={self.address}",
                f"--directory-path=local={self.disk}",
                f"--admin-fd={theirs.fileno()}",
            ],
            pass_fds=(theirs.fileno(),),
            stdout=subprocess.DEVNULL,
            stderr=self.stderr,
            text=True,
        )
        theirs.close()

    def admin_call(self, command, timeout=15):
        self.admin.stdin.write(command + "\n")
        self.admin.stdin.flush()
        readable, _, _ = select_readable([self.admin.stdout], timeout)
        if not readable:
            self.fail(f"admin command {command!r} did not answer in {timeout} s")
        answer = self.admin.stdout.readline()
        if not answer:
            self.fail(f"admin channel ended on {command!r}: {self.errors()}")
        return answer.strip()

    def fail(self, message):
        raise AssertionError(f"{self.name}: {message}\n{self.errors()}")

    def errors(self):
        self.stderr.flush()
        with open(self.stderr.name) as f:
            return f.read()[-4000:]

    def ready(self):
        deadline = time.time() + 30
        while time.time() < deadline:
            if self.process.poll() is not None:
                self.fail("exited before answering")
            try:
                request(self.port, "none")
                return
            except OSError:
                time.sleep(0.05)
        self.fail("does not answer")

    def stop(self):
        for process in (self.admin, self.process):
            if process.poll() is None:
                process.kill()
            process.wait()
        self.stderr.close()


def select_readable(files, timeout):
    import select

    try:
        return select.select(files, [], [], timeout)
    except InterruptedError:
        return [], [], []


class DynamicHandoffTest(unittest.TestCase):
    def cluster(self, stop_timeout_ms=10000):
        root = tempfile.mkdtemp(prefix="dynamic-handoff-")
        self.addCleanup(shutil.rmtree, root, True)
        bucket = os.path.join(root, "bucket")
        os.makedirs(bucket)
        source = os.path.join(root, "durable.js")
        with open(source, "w") as f:
            f.write(DO_WORKER)
        nodes = []
        for name in ("node0", "node1"):
            node = Node(root, name, bucket, stop_timeout_ms)
            self.addCleanup(node.stop)
            nodes.append(node)
        for node in nodes:
            node.ready()
        return nodes, source

    def test_websocket_closes_with_1001_and_peer_takes_over(self):
        nodes, source = self.cluster()
        node0, node1 = nodes
        for node in nodes:
            self.assertEqual(node.admin_call(f"do Counter ws-ns tenant/do {source}"), "added")
        self.assertEqual(request(node0.port, "do")[1], "1")
        sock, rest = ws_connect(node0.port, "do")
        started = time.time()
        self.assertEqual(node0.admin_call("remove tenant/do"), "removed")
        sock.settimeout(3)
        self.assertEqual(ws_read_close(sock, rest), (1001, "Durable Object is shutting down"))
        self.assertLess(time.time() - started, 2)
        sock.close()
        # The peer serves the object right after the close, without waiting out the in-flight
        # deadline. (Until the removed instance finishes stopping the object, the peer's route
        # still names it, and its request fails there; it takes over within the stop's first
        # moments.)
        deadline = time.time() + 2
        while True:
            status, body = request(node1.port, "do")
            if status == 200 or time.time() >= deadline:
                break
            time.sleep(0.05)
        self.assertEqual((status, body), (200, "2"))
        self.assertLess(time.time() - started, 2)

    def test_same_key_readded_on_same_node_waits_for_handoff(self):
        nodes, source = self.cluster()
        node0, node1 = nodes
        self.assertEqual(node0.admin_call(f"do Counter same-ns tenant/same {source}"), "added")
        self.assertEqual(request(node0.port, "same")[1], "1")
        self.assertEqual(request(node0.port, "same")[1], "2")
        held = {}

        def hold():
            held["result"] = request(node0.port, "same", "/hold?ms=2000", timeout=10)

        thread = threading.Thread(target=hold)
        thread.start()
        time.sleep(0.2)
        self.assertEqual(node0.admin_call("remove tenant/same"), "removed")
        started = time.time()
        self.assertEqual(
            node0.admin_call(f"do Counter same-ns tenant/same {source}"), "added"
        )
        waited = time.time() - started
        # The add waited for the handoff of the removed namespace (the held request finishes,
        # then the object stops), rather than opening the same objects beside it.
        self.assertGreater(waited, 0.5)
        thread.join()
        # Neither request overlapped the other's namespace: the held one committed 3, the next
        # counted on from it.
        self.assertEqual(held["result"], (200, "3"))
        self.assertEqual(request(node0.port, "same"), (200, "4"))

    def test_alarm_fires_after_readd_on_another_and_the_same_node(self):
        nodes, source = self.cluster()
        node0, node1 = nodes
        self.assertEqual(node0.admin_call(f"do Counter alarm-ns tenant/alarm {source}"), "added")
        self.assertEqual(request(node0.port, "alarm", "/set-alarm?ms=1200"), (200, "set"))
        self.assertEqual(node0.admin_call("remove tenant/alarm"), "removed")
        self.assertEqual(node1.admin_call(f"do Counter alarm-ns tenant/alarm {source}"), "added")
        # Nothing wakes the object: the alarm scheduled in its database must fire by itself,
        # where the Worker is now.
        time.sleep(2.5)
        self.assertEqual(request(node1.port, "alarm", "/status"), (200, '{"count":0,"fired":1}'))

        # Same node, same key.
        self.assertEqual(node1.admin_call(f"do Counter alarm2-ns tenant/alarm2 {source}"), "added")
        self.assertEqual(request(node1.port, "alarm2", "/set-alarm?ms=1200"), (200, "set"))
        self.assertEqual(node1.admin_call("remove tenant/alarm2"), "removed")
        self.assertEqual(node1.admin_call(f"do Counter alarm2-ns tenant/alarm2 {source}"), "added")
        time.sleep(2.5)
        self.assertEqual(request(node1.port, "alarm2", "/status"), (200, '{"count":0,"fired":1}'))

    def test_requests_during_removal_are_served_and_in_flight_ones_commit(self):
        nodes, source = self.cluster()
        node0, node1 = nodes
        # The same namespace on both nodes: node0's Worker leads the hot object, node1's reaches
        # it through its own namespace (a local binding), and a third Worker on node1 through a
        # remote Durable Object binding to node0.
        self.assertEqual(node0.admin_call(f"do Counter inflight-ns tenant/inflight {source}"), "added")
        self.assertEqual(node1.admin_call(f"do Counter inflight-ns tenant/inflight {source}"), "added")
        self.assertEqual(
            node1.admin_call(
                f"dobind tenant/caller {source} COUNTER tenant/inflight Counter {node0.address}"
            ),
            "added",
        )
        self.assertEqual(request(node0.port, "inflight"), (200, "1"))
        # A request sleeps in the object and then commits a write.
        held = {}

        def slow():
            held["result"] = request(node0.port, "inflight", "/sleep-write?ms=1200", timeout=15)

        thread = threading.Thread(target=slow)
        thread.start()
        time.sleep(0.2)
        # Requests arriving during the removal, at both nodes and through both bindings: each is
        # served where the object is, waiting for its handoff, and none fails.
        errors = []
        answered = []
        lock = threading.Lock()

        def hammer(port, route):
            while thread.is_alive():
                try:
                    status, body = request(port, route)
                except Exception as error:  # A dropped connection counts too.
                    status, body = None, repr(error)
                with lock:
                    if status == 200:
                        answered.append(int(body))
                    else:
                        errors.append((route, status, body))
                time.sleep(0.02)

        workers = [
            threading.Thread(target=hammer, args=(node0.port, "inflight")),
            threading.Thread(target=hammer, args=(node1.port, "inflight")),
            threading.Thread(target=hammer, args=(node1.port, "caller")),
        ]
        for t in workers:
            t.start()
        time.sleep(0.1)
        # Removing the Worker while a request is in flight answers at once; the handoff lets the
        # request finish and commit at its epoch before the object moves.
        started = time.time()
        self.assertEqual(node0.admin_call("remove tenant/inflight"), "removed")
        self.assertLess(time.time() - started, 1.0)
        thread.join()
        for t in workers:
            t.join()
        logs = f"node0:\n{node0.errors()}\nnode1:\n{node1.errors()}"
        self.assertEqual(held["result"][0], 200, f"{held}\n{logs}")
        self.assertEqual(errors, [], logs)
        # Every write counted once: the first, the slow one, and each answered request.
        answers = sorted(answered + [int(held["result"][1])])
        self.assertEqual(answers, list(range(2, 2 + len(answers))))
        status, body = request(node1.port, "inflight", "/status")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["count"], 1 + len(answers))

    def test_add_waiting_for_handoff_gives_up_at_the_stop_deadline(self):
        nodes, source = self.cluster(stop_timeout_ms=1200)
        node0, node1 = nodes
        self.assertEqual(node0.admin_call(f"do Counter slow-ns tenant/slow {source}"), "added")
        self.assertEqual(request(node0.port, "slow")[1], "1")
        held = {}

        def slow():
            try:
                held["result"] = request(node0.port, "slow", "/slow?ms=4000", timeout=10)
            except Exception as error:  # noqa: BLE001 - the removed Worker may cut it short
                held["result"] = error

        thread = threading.Thread(target=slow, daemon=True)
        thread.start()
        time.sleep(0.2)
        self.assertEqual(node0.admin_call("remove tenant/slow"), "removed")
        started = time.time()
        answer = node0.admin_call(
            f"do Counter slow-ns tenant/slow {source}", timeout=10
        )
        elapsed = time.time() - started
        # The stateless request holds the drain past the stop timeout; the add gives up at the
        # handoff's deadline with a clear error rather than holding the admin queue.
        self.assertTrue(answer.startswith("error: "), answer)
        self.assertIn("still being handed off", answer)
        self.assertLess(elapsed, 3)
        self.assertGreater(elapsed, 0.5)


if __name__ == "__main__":
    unittest.main()
