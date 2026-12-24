"""Bindings to a service or Durable Object namespace on another cluster instance.

Two or three real workerd nodes share a file:// bucket and a workerRouter. A dynamic Worker in
one node binds a service or a Durable Object namespace on another node by the cluster address
it advertises, and the tests cover fetch (streams, props, WebSockets), JS RPC (named entrypoint,
callbacks and stubs both ways, ReadableStreams), repointing a binding without reloading the
caller while calls are in flight, distinguishable errors for removed and unreachable targets,
cross-Worker Durable Object bindings routed to the object's leader, and a ctx.exports stub token
minted on one node and decoded on another.
"""

import base64
import json
import os
import select
import signal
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
    {extra_services}
  ],
  sockets = [
    ( name = "http", address = "*:0", http = (), service = "ingress" ),
  ],
  cluster = (
    bucket = "file://{bucket}",
    address = "127.0.0.1:0",
    key = "test-cluster-shared-secret-of-32-bytes",
    stopTimeoutMs = {stop_timeout_ms},
    unsafeTimeDivisor = {divisor},
  ),
);
"""


def free_port():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def select_readable(files, timeout):
    try:
        return select.select(files, [], [], timeout)
    except InterruptedError:
        return [], [], []


def request(port, route, path="/", timeout=15, method=None, body=None):
    url = f"http://127.0.0.1:{port}{path}"
    outgoing = urllib.request.Request(
        url, headers={"X-Worker-Route": route}, data=body, method=method
    )
    try:
        with urllib.request.urlopen(outgoing, timeout=timeout) as res:
            return res.status, res.read().decode()
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode()


def ws_connect(port, route, path="/ws"):
    sock = socket.create_connection(("127.0.0.1", port), timeout=5)
    key = base64.b64encode(os.urandom(16)).decode()
    sock.sendall(
        (
            f"GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nX-Worker-Route: {route}\r\n"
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


def ws_send_text(sock, text):
    payload = text.encode()
    mask = os.urandom(4)
    header = bytes([0x81])
    if len(payload) < 126:
        header += bytes([0x80 | len(payload)])
    else:
        header += bytes([0x80 | 126]) + struct.pack(">H", len(payload))
    masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
    sock.sendall(header + mask + masked)


def ws_read_text(sock, rest=b""):
    buf = rest
    while True:
        while len(buf) < 2:
            chunk = sock.recv(4096)
            if not chunk:
                raise AssertionError("WebSocket closed while waiting for a frame")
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
                raise AssertionError("WebSocket closed while reading a frame")
            buf += chunk
        payload = buf[offset : offset + length]
        buf = buf[offset + length :]
        if opcode == 1:
            return payload.decode(), buf


class Node:
    def __init__(
        self,
        root,
        name,
        bucket,
        divisor=4,
        stop_timeout_ms=10000,
        extra_services="",
        start=True,
        port=None,
        cluster_port=None,
    ):
        self.name = name
        self.port = port if port is not None else free_port()
        self.cluster_port = cluster_port if cluster_port is not None else free_port()
        self.address = f"127.0.0.1:{self.cluster_port}"
        self.disk = os.path.join(root, name)
        os.makedirs(self.disk)
        config = os.path.join(root, f"{name}.wd-test")
        with open(config, "w") as f:
            f.write(
                CONFIG.format(
                    bucket=bucket,
                    divisor=divisor,
                    stop_timeout_ms=stop_timeout_ms,
                    extra_services=extra_services,
                )
            )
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
        self.args = [
            WORKERD_BINARY,
            "serve",
            config,
            "config",
            "--experimental",
            f"--socket-addr=http=127.0.0.1:{self.port}",
            f"--cluster-addr={self.address}",
            f"--directory-path=local={self.disk}",
            f"--admin-fd={theirs.fileno()}",
        ]
        self.pass_fds = (theirs.fileno(),)
        self.theirs = theirs
        self.process = None
        if start:
            self.start()

    def start(self):
        if self.process is not None:
            return
        self.process = subprocess.Popen(
            self.args,
            pass_fds=self.pass_fds,
            stdout=subprocess.DEVNULL,
            stderr=self.stderr,
            text=True,
        )
        self.theirs.close()

    def admin_call(self, command, timeout=20):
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
        self.start()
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

    def kill_process(self):
        if self.process is not None and self.process.poll() is None:
            self.process.kill()
            self.process.wait()

    def stop(self):
        for process in (self.admin, self.process):
            if process is not None and process.poll() is None:
                process.kill()
            if process is not None:
                process.wait()
        self.stderr.close()


class RemoteBindingsTest(unittest.TestCase):
    def cluster(self, count=2, divisor=4, stop_timeout_ms=10000):
        root = tempfile.mkdtemp(prefix="remote-bindings-")
        self.addCleanup(shutil.rmtree, root, True)
        bucket = os.path.join(root, "bucket")
        os.makedirs(bucket)
        nodes = []
        for index in range(count):
            node = Node(
                root,
                f"node{index}",
                bucket,
                divisor=divisor,
                stop_timeout_ms=stop_timeout_ms,
            )
            self.addCleanup(node.stop)
            nodes.append(node)
        for node in nodes:
            node.ready()
        return root, nodes

    def write_source(self, root, name, source):
        path = os.path.join(root, name)
        with open(path, "w") as f:
            f.write(source)
        return path

    def add(self, node, command):
        answer = node.admin_call(command)
        self.assertEqual(answer, "added", f"{command}: {node.errors()}")
        return answer

    def test_service_binding_fetch_streams_props_and_websocket(self):
        root, nodes = self.cluster(2)
        b_node, a_node = nodes
        b_source = self.write_source(
            root,
            "b.js",
            """
import { WorkerEntrypoint } from 'cloudflare:workers';
export default class extends WorkerEntrypoint {
  async fetch(request) {
    const path = new URL(request.url).pathname;
    if (path === "/props") return new Response(JSON.stringify(this.ctx.props));
    if (path === "/stream") {
      return new Response(new ReadableStream({
        start(controller) {
          controller.enqueue(new TextEncoder().encode("part-one;"));
          controller.enqueue(new TextEncoder().encode("part-two"));
          controller.close();
        }
      }));
    }
    if (path === "/echo-body") return new Response(request.body);
    if (path === "/ws") {
      const pair = new WebSocketPair();
      const [client, server] = Object.values(pair);
      server.accept();
      server.addEventListener("message", (event) => server.send("B:" + event.data));
      return new Response(null, { status: 101, webSocket: client });
    }
    return new Response("default");
  }
}
""",
        )
        a_source = self.write_source(
            root,
            "a.js",
            """
function bodyStream() {
  return new ReadableStream({
    start(controller) {
      controller.enqueue(new TextEncoder().encode("uploaded:"));
      controller.enqueue(new TextEncoder().encode("bytes"));
      controller.close();
    }
  });
}
export default {
  async fetch(request, env) {
    const path = new URL(request.url).pathname;
    if (path === "/props") return env.B.fetch("http://b/props");
    if (path === "/stream") {
      const response = await env.B.fetch("http://b/stream");
      return new Response(await response.text());
    }
    if (path === "/upload") {
      const response = await env.B.fetch("http://b/echo-body", {
        method: "POST",
        body: bodyStream(),
      });
      return new Response(await response.text());
    }
    if (path === "/ws") return env.B.fetch(request);
    return new Response("A-default");
  }
};
""",
        )
        self.add(b_node, f"add tenant/Bfetch {b_source}")
        self.add(
            a_node,
            f'svcbind tenant/Afetch {a_source} B tenant/Bfetch {b_node.address} - '
            '{"from":"A","n":1}',
        )
        status, text = request(a_node.port, "Afetch", "/props")
        self.assertEqual((status, text), (200, '{"from":"A","n":1}'))
        self.assertEqual(
            request(a_node.port, "Afetch", "/stream"), (200, "part-one;part-two")
        )
        self.assertEqual(
            request(a_node.port, "Afetch", "/upload"), (200, "uploaded:bytes")
        )
        sock, rest = ws_connect(a_node.port, "Afetch")
        ws_send_text(sock, "hello")
        text, rest = ws_read_text(sock, rest)
        self.assertEqual(text, "B:hello")
        ws_send_text(sock, "again")
        text, rest = ws_read_text(sock, rest)
        self.assertEqual(text, "B:again")
        sock.close()

    def test_jsrpc_entrypoint_props_callbacks_stubs_streams_and_errors(self):
        root, nodes = self.cluster(2)
        b_node, a_node = nodes
        b_source = self.write_source(
            root,
            "b.js",
            """
import { WorkerEntrypoint, RpcTarget } from 'cloudflare:workers';
class RemoteStub extends RpcTarget {
  constructor(prefix) { super(); this.prefix = prefix; }
  echo(value) { return this.prefix + value; }
}
export class Rpc extends WorkerEntrypoint {
  greet(name) {
    return "hi " + name + " props=" + JSON.stringify(this.ctx.props);
  }
  async callBack(cb) { return "B got:" + await cb.echo("ping"); }
  makeStub() { return new RemoteStub("fromB:"); }
  streamOut() {
    return new ReadableStream({
      start(controller) {
        controller.enqueue(new TextEncoder().encode("stream-data"));
        controller.close();
      }
    });
  }
  async takeStream(stream) {
    return "in:" + await new Response(stream).text();
  }
  throwError() { throw new Error("boom from B"); }
  async fetch() { return new Response("fetch:" + JSON.stringify(this.ctx.props)); }
}
export default { async fetch() { return new Response("default"); } };
""",
        )
        a_source = self.write_source(
            root,
            "a.js",
            """
import { RpcTarget } from 'cloudflare:workers';
class Callback extends RpcTarget {
  echo(value) { return "A-cb:" + value; }
}
function inputStream() {
  return new ReadableStream({
    start(controller) {
      controller.enqueue(new TextEncoder().encode("from-A"));
      controller.close();
    }
  });
}
export default {
  async fetch(request, env) {
    const out = {};
    out.greet = await env.B.greet("x");
    out.fetch = await (await env.B.fetch("http://b/")).text();
    out.cb = await env.B.callBack(new Callback());
    const stub = await env.B.makeStub();
    out.stub = await stub.echo("y");
    const stream = await env.B.streamOut();
    out.stream = await new Response(stream).text();
    out.inStream = await env.B.takeStream(inputStream());
    try {
      await env.B.throwError();
    } catch (e) {
      out.error = e.message;
    }
    return Response.json(out);
  }
};
""",
        )
        self.add(b_node, f"add tenant/Brpc {b_source}")
        self.add(
            a_node,
            f'svcbind tenant/Arpc {a_source} B tenant/Brpc {b_node.address} Rpc '
            '{"who":"A"}',
        )
        status, text = request(a_node.port, "Arpc")
        self.assertEqual(status, 200, text)
        self.assertEqual(
            text,
            '{"greet":"hi x props={\\"who\\":\\"A\\"}","fetch":"fetch:{\\"who\\":\\"A\\"}",'
            '"cb":"B got:A-cb:ping","stub":"fromB:y","stream":"stream-data",'
            '"inStream":"in:from-A","error":"boom from B"}',
        )

    def test_repoint_keeps_inflight_calls_stubs_and_websockets_on_the_old_target(self):
        root, nodes = self.cluster(3)
        v1_node, v2_node, a_node = nodes
        def b_source(version):
            return f"""
import {{ WorkerEntrypoint, RpcTarget }} from 'cloudflare:workers';
class TagStub extends RpcTarget {{
  tag() {{ return '{version}-tag'; }}
}}
export class Rpc extends WorkerEntrypoint {{
  tag() {{ return '{version}'; }}
  async slow(ms) {{ await scheduler.wait(ms); return '{version}-slow'; }}
  makeStub() {{ return new TagStub(); }}
  async fetch(request) {{
    const path = new URL(request.url).pathname;
    if (path === '/ws') {{
      const pair = new WebSocketPair();
      const [client, server] = Object.values(pair);
      server.accept();
      server.addEventListener('message', (event) => server.send('{version}:' + event.data));
      return new Response(null, {{ status: 101, webSocket: client }});
    }}
    return new Response('{version}');
  }}
}}
export default {{ async fetch() {{ return new Response('{version}'); }} }};
"""
        a_source = self.write_source(
            root,
            "a.js",
            """
let requests = 0;
export default {
  async fetch(request, env) {
    requests++;
    const path = new URL(request.url).pathname;
    if (path === "/count") return new Response(String(requests));
    if (path === "/new") {
      const stub = await env.B.makeStub();
      return new Response(await stub.tag());
    }
    if (path === "/stub-stay") {
      const ms = Number(new URL(request.url).searchParams.get("ms") ?? 1000);
      const stub = await env.B.makeStub();
      await scheduler.wait(ms);
      return new Response(await stub.tag());
    }
    if (path === "/direct") return new Response(await env.B.tag());
    if (path === "/slow") {
      const ms = Number(new URL(request.url).searchParams.get("ms") ?? 1000);
      return new Response(await env.B.slow(ms));
    }
    if (path === "/ws") return env.B.fetch(request);
    return new Response("?");
  }
};
""",
        )
        v1_source = self.write_source(root, "b1.js", b_source("v1"))
        v2_source = self.write_source(root, "b2.js", b_source("v2"))
        self.add(v1_node, f"add tenant/Bv1 {v1_source}")
        self.add(v2_node, f"add tenant/Bv2 {v2_source}")
        self.add(
            a_node,
            f"svcbind tenant/A {a_source} B tenant/Bv1 {v1_node.address} Rpc",
        )
        self.assertEqual(request(a_node.port, "A", "/new"), (200, "v1-tag"))
        self.assertEqual(request(a_node.port, "A", "/direct"), (200, "v1"))
        count_before = request(a_node.port, "A", "/count")[1]

        slow = {}

        def run_slow():
            slow["result"] = request(a_node.port, "A", "/slow?ms=1500", timeout=15)

        def run_stub():
            slow["stub"] = request(a_node.port, "A", "/stub-stay?ms=1500", timeout=15)

        thread = threading.Thread(target=run_slow)
        stub_thread = threading.Thread(target=run_stub)
        thread.start()
        stub_thread.start()
        time.sleep(0.2)
        old_ws, old_rest = ws_connect(a_node.port, "A", "/ws")
        ws_send_text(old_ws, "one")
        self.assertEqual(ws_read_text(old_ws, old_rest)[0], "v1:one")
        old_rest = b""

        self.assertEqual(
            a_node.admin_call(f"repoint tenant/A B tenant/Bv2 {v2_node.address}"),
            "repointed",
        )
        deadline = time.time() + 5
        while True:
            status, text = request(a_node.port, "A", "/new")
            if status == 200:
                break
            if time.time() >= deadline:
                break
            time.sleep(0.05)
        self.assertEqual((status, text), (200, "v2-tag"))
        self.assertEqual(request(a_node.port, "A", "/direct"), (200, "v2"))

        # The WebSocket opened before the repoint stays with the old target; a new one goes to
        # the new one.
        ws_send_text(old_ws, "two")
        self.assertEqual(ws_read_text(old_ws, old_rest)[0], "v1:two")
        new_ws, new_rest = ws_connect(a_node.port, "A", "/ws")
        ws_send_text(new_ws, "three")
        self.assertEqual(ws_read_text(new_ws, new_rest)[0], "v2:three")
        new_ws.close()
        old_ws.close()

        thread.join()
        stub_thread.join()
        self.assertEqual(slow["result"], (200, "v1-slow"))
        # The RPC stub made before the repoint stays with the old target, in that request.
        self.assertEqual(slow["stub"], (200, "v1-tag"))
        # The caller was not reloaded: its module counter went on, and calls reach the new target.
        count_after = int(request(a_node.port, "A", "/count")[1])
        self.assertGreater(count_after, int(count_before) + 3)
        self.assertEqual(request(a_node.port, "A", "/new"), (200, "v2-tag"))

    def test_removed_unreachable_and_repointed_targets(self):
        root, nodes = self.cluster(2)
        b_node, a_node = nodes
        b_source = self.write_source(
            root,
            "b.js",
            """export default { async fetch() { return new Response("B"); } };""",
        )
        a_source = self.write_source(
            root,
            "a.js",
            """
export default {
  async fetch(request, env) {
    try {
      const response = await env.B.fetch("http://b/");
      return new Response("ok:" + await response.text());
    } catch (e) {
      return new Response("error:" + e.message);
    }
  }
};
""",
        )
        self.add(b_node, f"add tenant/Berr {b_source}")
        self.add(
            a_node,
            f"svcbind tenant/Aerr {a_source} B tenant/Berr {b_node.address}",
        )
        self.assertEqual(request(a_node.port, "Aerr"), (200, "ok:B"))

        self.assertEqual(b_node.admin_call("remove tenant/Berr"), "removed")
        status, text = request(a_node.port, "Aerr")
        self.assertEqual(status, 200)
        self.assertTrue(text.startswith("error:remote target not found:"), text)
        self.assertIn("tenant/Berr", text)

        # An address no live member advertises is unavailable, and says so differently.
        self.assertEqual(
            a_node.admin_call("repoint tenant/Aerr B tenant/Berr 127.0.0.1:1"),
            "repointed",
        )
        status, text = request(a_node.port, "Aerr")
        self.assertEqual(status, 200)
        self.assertTrue(text.startswith("error:remote target unavailable:"), text)
        self.assertIn("127.0.0.1:1", text)

        # Repoint back at a live instance with the service again, and retry.
        self.add(b_node, f"add tenant/Berr {b_source}")
        self.assertEqual(
            a_node.admin_call(f"repoint tenant/Aerr B tenant/Berr {b_node.address}"),
            "repointed",
        )
        self.assertEqual(request(a_node.port, "Aerr"), (200, "ok:B"))

        # A live instance whose service is gone is not found, not unavailable.
        self.assertEqual(b_node.admin_call("remove tenant/Berr"), "removed")
        status, text = request(a_node.port, "Aerr")
        self.assertTrue(text.startswith("error:remote target not found:"), text)

        # A target process that dies: its session breaks or its address stops answering, which is
        # unavailable.
        self.add(b_node, f"add tenant/Berr {b_source}")
        self.assertEqual(request(a_node.port, "Aerr"), (200, "ok:B"))
        b_node.kill_process()
        deadline = time.time() + 8
        while True:
            status, text = request(a_node.port, "Aerr")
            if text.startswith("error:remote target unavailable:") or time.time() >= deadline:
                break
            time.sleep(0.1)
        self.assertTrue(text.startswith("error:remote target unavailable:"), text)

        # Repoint fails clearly for a binding that is not remote and for one that is missing.
        self.assertEqual(
            a_node.admin_call(f"repoint tenant/Aerr NOPE tenant/Berr {b_node.address}"),
            "notFound",
        )
        local_source = self.write_source(
            root,
            "local.js",
            """export default { async fetch() { return new Response("local"); } };""",
        )
        local_caller = self.write_source(
            root,
            "local-caller.js",
            """export default {
  async fetch(request, env) { return new Response(await (await env.B.fetch("http://b/")).text()); }
};
""",
        )
        self.add(a_node, f"add tenant/LocalTarget {local_source}")
        self.add(
            a_node,
            f"svcbind tenant/LocalCaller {local_caller} B tenant/LocalTarget -",
        )
        self.assertEqual(request(a_node.port, "LocalCaller"), (200, "local"))
        self.assertEqual(
            a_node.admin_call(
                f"repoint tenant/LocalCaller B tenant/LocalTarget {a_node.address}"
            ),
            "notRemote",
        )

    def test_binding_targeting_own_address_resolves_locally(self):
        root, nodes = self.cluster(2)
        b_node, a_node = nodes
        b_source = self.write_source(
            root,
            "b.js",
            """export default { async fetch() { return new Response("B-on-" + "same"); } };""",
        )
        a_source = self.write_source(
            root,
            "a.js",
            """export default {
  async fetch(request, env) { return new Response(await (await env.B.fetch("http://b/")).text()); }
};
""",
        )
        self.add(b_node, f"add tenant/Blocal {b_source}")
        self.add(
            b_node,
            f"svcbind tenant/Alocal {a_source} B tenant/Blocal {b_node.address}",
        )
        self.assertEqual(request(b_node.port, "Alocal"), (200, "B-on-" + "same"))

    def test_cross_worker_durable_object_binding_routes_to_leader(self):
        root, nodes = self.cluster(3)
        b1_node, b2_node, a_node = nodes
        def do_source(label):
            return f"""
export class Counter {{
  constructor(state) {{ this.state = state; }}
  async fetch() {{
    const n = ((await this.state.storage.get("n")) ?? 0) + 1;
    await this.state.storage.put("n", n);
    return new Response("{label}:" + n);
  }}
}}
export default {{
  fetch(request, env) {{
    return env.COUNTER.get(env.COUNTER.idFromName("one")).fetch(request);
  }}
}};
"""
        b1_source = self.write_source(root, "b1.js", do_source("v1"))
        b2_source = self.write_source(root, "b2.js", do_source("v2"))
        a_source = self.write_source(
            root,
            "a.js",
            """
export default {
  async fetch(request, env) {
    try {
      const stub = env.DO.get(env.DO.idFromName("one"));
      return new Response(await (await stub.fetch("http://do/")).text());
    } catch (e) {
      return new Response("error:" + e.message);
    }
  }
};
""",
        )
        self.add(b1_node, f"do Counter cross-do-ns tenant/Bdo {b1_source}")
        self.assertEqual(request(b1_node.port, "Bdo"), (200, "v1:1"))
        # The object is led by b1_node. A second Worker with the same namespace runs on another
        # node, and A, on a third node with neither Worker's code, binds the namespace there.
        self.add(b2_node, f"do Counter cross-do-ns tenant/Bdo {b2_source}")
        self.add(
            a_node,
            f"dobind tenant/Ado {a_source} DO tenant/Bdo Counter {b1_node.address}",
        )
        # The object is still led on b1_node, so it runs the code there; A's request was routed
        # through b2_node's namespace to that leader.
        self.assertEqual(request(a_node.port, "Ado"), (200, "v1:2"))
        self.assertEqual(request(b1_node.port, "Bdo"), (200, "v1:3"))

        # Repoint the binding to b2_node's namespace: the same object, same storage, still led
        # where it was.
        self.assertEqual(
            a_node.admin_call(f"repoint tenant/Ado DO tenant/Bdo {b2_node.address}"),
            "repointed",
        )
        self.assertEqual(request(a_node.port, "Ado"), (200, "v1:4"))

        # Remove the Worker that leads the object: it hands off to b2_node's, and the binding
        # keeps reaching the same object.
        self.assertEqual(b1_node.admin_call("remove tenant/Bdo"), "removed")
        deadline = time.time() + 5
        while True:
            status, text = request(a_node.port, "Ado")
            if (status == 200 and not text.startswith("error:")) or time.time() >= deadline:
                break
            time.sleep(0.05)
        self.assertEqual((status, text), (200, "v2:5"))
        self.assertEqual(request(b2_node.port, "Bdo"), (200, "v2:6"))

        self.assertEqual(b2_node.admin_call("remove tenant/Bdo"), "removed")
        status, text = request(a_node.port, "Ado")
        self.assertEqual(status, 200)
        self.assertTrue(text.startswith("error:remote target not found:"), text)

        # A binding to a service the target does not have is accepted when it is added; its
        # first use fails with the remote target's error.
        self.add(
            a_node,
            f"dobind tenant/AdoBad {a_source} DO tenant/NoSuch Counter {b1_node.address}",
        )
        status, text = request(a_node.port, "AdoBad")
        self.assertEqual(status, 200)
        self.assertTrue(text.startswith("error:remote target not found:"), text)

    def test_mutually_bound_durable_object_workers_add_cold_and_reach_each_other(self):
        root, nodes = self.cluster(2)
        a_node, b_node = nodes
        def pair_source(label):
            return f"""
export class Counter {{
  constructor(state) {{ this.state = state; }}
  async fetch() {{
    const n = ((await this.state.storage.get("n")) ?? 0) + 1;
    await this.state.storage.put("n", n);
    return new Response("{label}:" + n);
  }}
}}
export default {{
  async fetch(request, env) {{
    const ns = new URL(request.url).pathname === "/peer" ? env.PEER : env.SELF;
    const stub = ns.get(ns.idFromName("one"));
    return new Response(await (await stub.fetch("http://do/")).text());
  }}
}};
"""
        a_source = self.write_source(root, "pair-a.js", pair_source("A"))
        b_source = self.write_source(root, "pair-b.js", pair_source("B"))
        # Neither Worker is loaded yet when the first one is added: its binding to the other
        # must not need the target to exist until it is used.
        self.add(
            a_node,
            f"dopair tenant/A {a_source} Counter pair-a PEER tenant/B Counter {b_node.address}",
        )
        self.add(
            b_node,
            f"dopair tenant/B {b_source} Counter pair-b PEER tenant/A Counter {a_node.address}",
        )
        self.assertEqual(request(a_node.port, "A", "/peer"), (200, "B:1"))
        self.assertEqual(request(b_node.port, "B", "/peer"), (200, "A:1"))
        self.assertEqual(request(a_node.port, "A", "/self"), (200, "A:2"))
        self.assertEqual(request(b_node.port, "B", "/self"), (200, "B:2"))

    def test_remote_ephemeral_durable_object_binding(self):
        root = tempfile.mkdtemp(prefix="remote-bindings-ephemeral-")
        self.addCleanup(shutil.rmtree, root, True)
        bucket = os.path.join(root, "bucket")
        os.makedirs(bucket)
        target_source = """
export class Eph {
  constructor(state) { this.id = state.id; }
  async fetch() { return new Response("ef:" + this.id); }
}
export default {
  fetch(request, env) { return env.SELF.get("one").fetch(request); }
};
"""
        target_service = f"""( name = "tenant/Eph", worker = (
      modules = [(name = "worker.js", esModule = {json.dumps(target_source)})],
      compatibilityDate = "2026-01-01",
      durableObjectNamespaces = [(className = "Eph", ephemeralLocal = void)],
      durableObjectStorage = (localDisk = "local"),
      bindings = [(name = "SELF", durableObjectNamespace = (className = "Eph"))],
    ) ),"""
        target = Node(root, "node0", bucket, extra_services=target_service)
        caller = Node(root, "node1", bucket)
        self.addCleanup(caller.stop)
        self.addCleanup(target.stop)
        target.ready()
        caller.ready()
        caller_source = self.write_source(
            root,
            "caller.js",
            """
export default {
  async fetch(request, env) {
    try {
      const stub = env.EPH.get("one");
      return new Response(await (await stub.fetch("http://do/")).text());
    } catch (e) {
      return new Response("error:" + e.message);
    }
  }
};
""",
        )
        self.add(
            caller,
            f"dobind tenant/Ec {caller_source} EPH tenant/Eph Eph {target.address}",
        )
        self.assertEqual(request(caller.port, "Ec"), (200, "ef:one"))

    def test_static_remote_durable_object_binding_starts_before_its_target(self):
        root = tempfile.mkdtemp(prefix="remote-bindings-static-")
        self.addCleanup(shutil.rmtree, root, True)
        bucket = os.path.join(root, "bucket")
        os.makedirs(bucket)
        # Ports and addresses are allocated before either process starts, so A's static config
        # can name B while B is down.
        first_cluster_port = free_port()
        second_cluster_port = free_port()
        first_address = f"127.0.0.1:{first_cluster_port}"
        second_address = f"127.0.0.1:{second_cluster_port}"

        def static_worker(name, peer_service, peer_address):
            source = """
export class Counter {
  constructor(state) { this.state = state; }
  async fetch() {
    const n = ((await this.state.storage.get("n")) ?? 0) + 1;
    await this.state.storage.put("n", n);
    return new Response("static:" + n);
  }
}
export default {
  fetch(request, env) {
    const stub = env.SELF.get(env.SELF.idFromName("one"));
    return stub.fetch(request);
  }
};
"""
            if peer_service is not None:
                source = source.replace(
                    """  fetch(request, env) {
    const stub = env.SELF.get(env.SELF.idFromName("one"));
    return stub.fetch(request);
  }""",
                    """  async fetch(request, env) {
    try {
      const stub = env.PEER.get(env.PEER.idFromName("one"));
      return await stub.fetch("http://do/");
    } catch (e) {
      return new Response("error:" + e.message, { status: 500 });
    }
  }""",
                )
            bindings = """(name = "SELF", durableObjectNamespace = (className = "Counter"))"""
            if peer_service is not None:
                bindings += f""",
        (name = "PEER", durableObjectNamespace = (
          className = "Counter", serviceName = "{peer_service}",
          clusterAddress = "{peer_address}"
        ))"""
            return f"""( name = "{name}", worker = (
      modules = [(name = "worker.js", esModule = {json.dumps(source)})],
      compatibilityDate = "2026-01-01",
      durableObjectNamespaces = [(className = "Counter", uniqueKey = "static-do")],
      durableObjectStorage = (localDisk = "local"),
      bindings = [{bindings}],
    ) ),"""

        first = Node(
            root,
            "node0",
            bucket,
            port=free_port(),
            cluster_port=first_cluster_port,
            extra_services=static_worker("tenant/Static", "tenant/Target", second_address),
            start=False,
        )
        second = Node(
            root,
            "node1",
            bucket,
            port=free_port(),
            cluster_port=second_cluster_port,
            extra_services=static_worker("tenant/Target", None, None),
            start=False,
        )
        self.addCleanup(first.stop)
        self.addCleanup(second.stop)
        first.start()
        first.ready()
        # The target is down: the static Worker started, and its first use reports the target
        # unavailable.
        status, text = request(first.port, "Static", "/")
        self.assertEqual(status, 500, text)
        self.assertIn("remote target unavailable", text)
        second.start()
        second.ready()
        self.assertEqual(request(first.port, "Static", "/"), (200, "static:1"))
        self.assertEqual(request(second.port, "Target", "/"), (200, "static:2"))

    def test_context_exports_token_decodes_on_another_instance(self):
        root, nodes = self.cluster(2)
        first, second = nodes
        source = self.write_source(
            root,
            "token.js",
            """
import { DurableObject, WorkerEntrypoint } from 'cloudflare:workers';
export class Target extends WorkerEntrypoint {
  ping(value) { return "T:" + this.ctx.props.tag + ":" + value; }
}
export class Store extends DurableObject {
  async fetch(request) {
    const path = new URL(request.url).pathname;
    if (path === "/store") {
      const stub = this.ctx.exports.Target({ props: { tag: "stored" } });
      await this.ctx.storage.put("stub", stub);
      return new Response("stored");
    }
    if (path === "/use") {
      const stub = await this.ctx.storage.get("stub");
      return new Response(await stub.ping("q"));
    }
    if (path === "/store-actor") {
      const stub = this.ctx.exports.Store.getByName("peer");
      await this.ctx.storage.put("actorStub", stub);
      return new Response("stored-actor");
    }
    if (path === "/use-actor") {
      const stub = await this.ctx.storage.get("actorStub");
      const response = await stub.fetch("http://do/inc");
      return new Response(await response.text());
    }
    if (path === "/inc") {
      const n = ((await this.ctx.storage.get("n")) ?? 0) + 1;
      await this.ctx.storage.put("n", n);
      return new Response("peer:" + n);
    }
    return new Response("?");
  }
}
export default {
  fetch(request, env) {
    return env.COUNTER.get(env.COUNTER.idFromName("one")).fetch(request);
  }
};
""",
        )
        self.add(
            first,
            f"do Store token-ns tenant/Btoken {source} allow_irrevocable_stub_storage",
        )
        self.assertEqual(request(first.port, "Btoken", "/store"), (200, "stored"))
        self.assertEqual(request(first.port, "Btoken", "/store-actor"), (200, "stored-actor"))
        # Move the Worker and its object to the other instance; the stored stubs' tokens were
        # minted on `first`'s node and are decoded on `second`.
        self.assertEqual(first.admin_call("remove tenant/Btoken"), "removed")
        self.add(
            second,
            f"do Store token-ns tenant/Btoken {source} allow_irrevocable_stub_storage",
        )
        deadline = time.time() + 5
        while True:
            status, text = request(second.port, "Btoken", "/use")
            if status == 200 or time.time() >= deadline:
                break
            time.sleep(0.05)
        self.assertEqual((status, text), (200, "T:stored:q"))
        self.assertEqual(request(second.port, "Btoken", "/use-actor"), (200, "peer:1"))
        self.assertEqual(request(second.port, "Btoken", "/use-actor"), (200, "peer:2"))



    # =================================================================================
    # Multi-member Durable Object workers (T72d3)

    ALARM_SOURCE = """
import { DurableObject } from 'cloudflare:workers';
export class Alarm extends DurableObject {
  async fetch(request) {
    const url = new URL(request.url);
    const path = url.pathname;
    if (path === "/set-alarm") {
      const ms = Number(url.searchParams.get("ms") ?? 1000);
      await this.ctx.storage.setAlarm(Date.now() + ms);
      return new Response("set");
    }
    if (path === "/stats") {
      const n = (await this.ctx.storage.get("n")) ?? 0;
      const fired = (await this.ctx.storage.get("fired")) ?? 0;
      return new Response(JSON.stringify({ n, fired }));
    }
    if (path === "/mark") {
      const fired = ((await this.ctx.storage.get("fired")) ?? 0) + 1;
      await this.ctx.storage.put("fired", fired);
      return new Response(String(fired));
    }
    if (path === "/inc") {
      const n = ((await this.ctx.storage.get("n")) ?? 0) + 1;
      await this.ctx.storage.put("n", n);
      return new Response("{label}:" + n);
    }
    return new Response("alarm:" + path);
  }
  async alarm() {
    const fired = ((await this.ctx.storage.get("fired")) ?? 0) + 1;
    await this.ctx.storage.put("fired", fired);
    const watch = this.env.COUNTER.get(this.env.COUNTER.idFromName("watch"));
    await watch.fetch("http://do/mark");
  }
}
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const delay = Number(url.searchParams.get("delay") ?? 0);
    if (delay) await scheduler.wait(delay);
    const id = url.searchParams.get("id") || "one";
    return env.COUNTER.get(env.COUNTER.idFromName(id)).fetch(request);
  }
};
"""

    def alarm_source(self, label):
        return self.ALARM_SOURCE.replace("{label}", label)

    def mover_source(self, label):
        return f"""
import {{ DurableObject }} from 'cloudflare:workers';
export class Mover extends DurableObject {{
  async fetch(request) {{
    const n = ((await this.ctx.storage.get("n")) ?? 0) + 1;
    await this.ctx.storage.put("n", n);
    return new Response("{label}:" + n);
  }}
}}
export default {{
  fetch(request, env) {{
    const url = new URL(request.url);
    const id = url.searchParams.get("id") || "one";
    return env.COUNTER.get(env.COUNTER.idFromName(id)).fetch(request);
  }}
}};
"""

    def bucket_meta_files(self, root):
        bucket = os.path.join(root, "bucket")
        paths = []
        for dirpath, _, filenames in os.walk(os.path.join(bucket, "tree")):
            if "m" in filenames:
                paths.append(os.path.join(dirpath, "m"))
        objects = os.path.join(bucket, "objects")
        if os.path.isdir(objects):
            for name in os.listdir(objects):
                path = os.path.join(objects, name)
                if os.path.isfile(path):
                    paths.append(path)
        return paths

    def bucket_keys(self, root):
        keys = []
        for path in self.bucket_meta_files(root):
            try:
                with open(path) as f:
                    meta = json.load(f)
            except (OSError, json.JSONDecodeError):
                continue
            key = meta.get("key")
            if key is not None:
                keys.append(key)
        return keys

    def bucket_object(self, root, key):
        for path in self.bucket_meta_files(root):
            try:
                with open(path) as f:
                    meta = json.load(f)
            except (OSError, json.JSONDecodeError):
                continue
            if meta.get("key") != key:
                continue
            inline = meta.get("inline")
            if inline is not None:
                return base64.b64decode(inline)
            blobs = meta.get("blobs") or []
            if not blobs:
                return b""
            with open(
                os.path.join(root, "bucket", "blobs", blobs[0][0]), "rb"
            ) as blob:
                return blob.read()
        raise FileNotFoundError(key)

    def bucket_key_name(self, key):
        return key.removeprefix("v1/")

    def bucket_nodes(self, root):
        ids = {}
        for key in self.bucket_keys(root):
            name = self.bucket_key_name(key)
            if name.startswith("nodes/") and name.endswith(".json"):
                record = json.loads(self.bucket_object(root, key))
                ids[record.get("address")] = record.get("node")
        return ids

    def node_id(self, root, node):
        deadline = time.time() + 10
        while time.time() < deadline:
            found = self.bucket_nodes(root).get(node.address)
            if found:
                return found
            time.sleep(0.05)
        self.fail(f"{node.name} has no node record")

    def alarm_files(self, root, node_id):
        prefix = f"alarms/{node_id}/"
        return [
            key
            for key in self.bucket_keys(root)
            if self.bucket_key_name(key).startswith(prefix)
        ]

    def leader_records(self, root):
        records = {}
        for key in self.bucket_keys(root):
            name = self.bucket_key_name(key)
            if name.startswith("do/") and name.endswith("/leader.json"):
                records[name] = json.loads(self.bucket_object(root, key))
        return records

    def wait_for_alarm_files(self, root, node_id, timeout=6):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self.alarm_files(root, node_id):
                return True
            time.sleep(0.05)
        return False

    def alarm_count(self, node, obj_id="watch", timeout=10, route="Alarm"):
        deadline = time.time() + timeout
        last = 0
        while time.time() < deadline:
            status, text = request(node.port, route, f"/stats?id={obj_id}")
            if status == 200:
                last = json.loads(text)["fired"]
                if last > 0:
                    return last
            time.sleep(0.2)
        return last

    def test_second_member_joining_does_not_take_alarms(self):
        root, nodes = self.cluster(2)
        first, second = nodes
        source = self.write_source(root, "alarm.js", self.alarm_source("A"))
        self.add(first, f"do Alarm mm-alarm tenant/Alarm {source}")
        self.assertEqual(request(first.port, "Alarm", "/set-alarm?id=one&ms=60000"), (200, "set"))
        first_id = self.node_id(root, first)
        second_id = self.node_id(root, second)
        self.assertTrue(self.wait_for_alarm_files(root, first_id), "first member indexed no alarm")
        # Adding the same DO Worker on a second member must not move the live holder's alarms.
        self.add(second, f"do Alarm mm-alarm tenant/Alarm {source}")
        time.sleep(0.5)
        self.assertTrue(self.alarm_files(root, first_id), "first member lost its alarm entries")
        self.assertEqual(self.alarm_files(root, second_id), [])

    def test_alarm_set_on_removed_member_fires_on_remaining_holder(self):
        root, nodes = self.cluster(2)
        first, second = nodes
        source = self.write_source(root, "alarm.js", self.alarm_source("A"))
        self.add(first, f"do Alarm mm-alarm tenant/Alarm {source}")
        self.add(second, f"do Alarm mm-alarm tenant/Alarm {source}")
        # The watch object exists so the alarm can report without opening `one`.
        self.assertEqual(request(first.port, "Alarm", "/stats?id=watch"), (200, '{"n":0,"fired":0}'))
        # Object `one` is led by first; its alarm index entry is written by first.
        self.assertEqual(request(first.port, "Alarm", "/set-alarm?id=one&ms=5000"), (200, "set"))
        first_id = self.node_id(root, first)
        self.assertTrue(self.wait_for_alarm_files(root, first_id))
        self.assertEqual(first.admin_call("remove tenant/Alarm"), "removed")
        fired = self.alarm_count(second, "watch", timeout=15)
        self.assertGreaterEqual(fired, 1, "the alarm did not fire on the remaining holder")

    def test_dead_nodes_alarms_go_only_to_holders(self):
        root, nodes = self.cluster(3, divisor=8)
        first, holder, bystander = nodes
        source = self.write_source(root, "alarm.js", self.alarm_source("A"))
        self.add(first, f"do Alarm mm-alarm tenant/Alarm {source}")
        self.add(holder, f"do Alarm mm-alarm tenant/Alarm {source}")
        self.assertEqual(request(first.port, "Alarm", "/stats?id=watch"), (200, '{"n":0,"fired":0}'))
        objects = [f"obj{i}" for i in range(8)]
        for obj in objects:
            self.assertEqual(
                request(first.port, "Alarm", f"/set-alarm?id={obj}&ms=5000"), (200, "set")
            )
        first_id = self.node_id(root, first)
        holder_id = self.node_id(root, holder)
        bystander_id = self.node_id(root, bystander)
        self.assertTrue(self.wait_for_alarm_files(root, first_id))
        first.kill_process()
        deadline = time.time() + 20
        fired = 0
        while time.time() < deadline:
            status, text = request(holder.port, "Alarm", "/stats?id=watch")
            if status == 200:
                fired = json.loads(text)["fired"]
                if fired >= len(objects):
                    break
            time.sleep(0.2)
        self.assertEqual(fired, len(objects), "not every alarm fired on a holder")
        self.assertEqual(self.alarm_files(root, bystander_id), [])
        time.sleep(0.5)
        self.assertEqual(self.alarm_files(root, bystander_id), [])

    def test_token_survives_removal_of_its_member(self):
        root, nodes = self.cluster(2)
        first, second = nodes
        source = self.write_source(
            root,
            "token.js",
            """
import { DurableObject } from 'cloudflare:workers';
export class Store extends DurableObject {
  async fetch(request) {
    const path = new URL(request.url).pathname;
    if (path === "/store") {
      const stub = this.ctx.exports.Store.getByName("peer");
      await this.ctx.storage.put("stub", stub);
      return new Response("stored");
    }
    if (path === "/use") {
      const stub = await this.ctx.storage.get("stub");
      const response = await stub.fetch("http://do/inc");
      return new Response(await response.text());
    }
    if (path === "/inc") {
      const n = ((await this.ctx.storage.get("n")) ?? 0) + 1;
      await this.ctx.storage.put("n", n);
      return new Response("peer:" + n);
    }
    return new Response("?");
  }
}
export default {
  fetch(request, env) {
    return env.COUNTER.get(env.COUNTER.idFromName("one")).fetch(request);
  }
};
""",
        )
        for node in (first, second):
            self.add(
                node,
                f"do Store mm-token tenant/Token {source} allow_irrevocable_stub_storage",
            )
        self.assertEqual(request(first.port, "Token", "/store"), (200, "stored"))
        self.assertEqual(first.admin_call("remove tenant/Token"), "removed")
        deadline = time.time() + 8
        while True:
            status, text = request(second.port, "Token", "/use")
            if status == 200 or time.time() >= deadline:
                break
            time.sleep(0.05)
        self.assertEqual((status, text), (200, "peer:1"))
        self.assertEqual(request(second.port, "Token", "/use"), (200, "peer:2"))

    def test_draining_node_successor_is_a_holder(self):
        root, nodes = self.cluster(3)
        first, holder, bystander = nodes
        source_a = self.write_source(root, "succ-a.js", self.alarm_source("A"))
        source_b = self.write_source(root, "succ-b.js", self.alarm_source("B"))
        self.add(first, f"do Alarm mm-succ tenant/Succ {source_a}")
        self.add(holder, f"do Alarm mm-succ tenant/Succ {source_b}")
        self.assertEqual(request(first.port, "Succ", "/inc?id=x"), (200, "A:1"))
        result = {}

        def delayed():
            result["answer"] = request(
                first.port, "Succ", "/inc?id=x&delay=700", timeout=15
            )

        thread = threading.Thread(target=delayed)
        thread.start()
        time.sleep(0.15)
        first.process.send_signal(signal.SIGTERM)
        thread.join(timeout=15)
        # The draining node chose the holder, never the bystander.
        self.assertEqual(result.get("answer"), (200, "B:2"))
        self.assertEqual(request(holder.port, "Succ", "/inc?id=x"), (200, "B:3"))

    def test_move_actors_moves_half_to_target_and_sticks(self):
        root, nodes = self.cluster(2)
        first, second = nodes

        def mover_source(label):
            return f"""
import {{ DurableObject }} from 'cloudflare:workers';
export class Mover extends DurableObject {{
  async fetch(request) {{
    const n = ((await this.ctx.storage.get("n")) ?? 0) + 1;
    await this.ctx.storage.put("n", n);
    return new Response("{label}:" + n);
  }}
}}
export default {{
  fetch(request, env) {{
    const url = new URL(request.url);
    const id = url.searchParams.get("id") || "one";
    return env.COUNTER.get(env.COUNTER.idFromName(id)).fetch(request);
  }}
}};
"""

        source_a = self.write_source(root, "mover-a.js", mover_source("A"))
        source_b = self.write_source(root, "mover-b.js", mover_source("B"))
        objects = [f"obj{i}" for i in range(8)]
        hot = objects[:4]
        self.add(first, f"do Mover mm-move tenant/Mover {source_a}")
        self.add(second, f"do Mover mm-move tenant/Mover {source_b}")
        # All objects start led by first.
        for obj in objects:
            self.assertEqual(request(first.port, "Mover", f"/?id={obj}"), (200, "A:1"))
        # Make the first half hotter (count 3 rather than 1).
        for obj in hot:
            for expected in (2, 3):
                self.assertEqual(
                    request(first.port, "Mover", f"/?id={obj}"), (200, f"A:{expected}")
                )
        moved = first.admin_call(f"move tenant/Mover 0.5 {second.address}")
        self.assertEqual(moved, "moved 4")
        # All objects keep their data; the four hottest were moved.
        for obj in objects:
            label = "B" if obj in hot else "A"
            expected = 4 if obj in hot else 2
            self.assertEqual(
                request(second.port, "Mover", f"/?id={obj}"), (200, f"{label}:{expected}")
            )
        # The moved objects stay on the target when requested through the old leader,
        # and the old leader does not re-claim them.
        for _ in range(3):
            for obj in hot:
                status, text = request(first.port, "Mover", f"/?id={obj}")
                self.assertEqual(status, 200)
                self.assertTrue(text.startswith("B:"), text)
        time.sleep(0.8)
        for obj in hot:
            label = "B"
            status, text = request(first.port, "Mover", f"/?id={obj}")
            self.assertEqual(status, 200)
            self.assertTrue(text.startswith("B:"), text)
        for obj in objects[4:]:
            status, text = request(first.port, "Mover", f"/?id={obj}")
            self.assertEqual(status, 200)
            self.assertTrue(text.startswith("A:"), text)

    def test_moved_objects_are_claimed_when_target_removed_before_opening(self):
        root, nodes = self.cluster(2)
        first, second = nodes
        source_a = self.write_source(root, "mover-drop-a.js", self.mover_source("A"))
        source_b = self.write_source(root, "mover-drop-b.js", self.mover_source("B"))
        objects = [f"obj{i}" for i in range(8)]
        hot = objects[:4]
        self.add(first, f"do Mover mm-drop tenant/MoverDrop {source_a}")
        self.add(second, f"do Mover mm-drop tenant/MoverDrop {source_b}")
        for obj in objects:
            self.assertEqual(request(first.port, "MoverDrop", f"/?id={obj}"), (200, "A:1"))
        for obj in hot:
            self.assertEqual(request(first.port, "MoverDrop", f"/?id={obj}"), (200, "A:2"))
        self.assertEqual(
            first.admin_call(f"move tenant/MoverDrop 0.5 {second.address}"), "moved 4"
        )
        # Remove the target before it ever opens the moved objects.
        self.assertEqual(second.admin_call("remove tenant/MoverDrop"), "removed")
        first_id = self.node_id(root, first)
        started = time.time()
        for obj in objects:
            expected = "A:3" if obj in hot else "A:2"
            self.assertEqual(
                request(first.port, "MoverDrop", f"/?id={obj}", timeout=5),
                (200, expected),
            )
        self.assertLess(time.time() - started, 4.0)
        self.assertTrue(
            all(r.get("node") == first_id for r in self.leader_records(root).values())
        )

    def test_moved_objects_survive_target_removal_and_worker_replacement(self):
        root, nodes = self.cluster(2)
        first, second = nodes
        source_a = self.write_source(root, "mover-flip-a.js", self.mover_source("A"))
        source_b = self.write_source(root, "mover-flip-b.js", self.mover_source("B"))
        source_v2 = self.write_source(root, "mover-flip-v2.js", self.mover_source("C"))
        objects = [f"obj{i}" for i in range(8)]
        self.add(first, f"do Mover mm-flip tenant/Flip {source_a}")
        self.add(second, f"do Mover mm-flip tenant/Flip {source_b}")
        for obj in objects:
            self.assertEqual(request(first.port, "Flip", f"/?id={obj}"), (200, "A:1"))
        self.assertEqual(
            first.admin_call(f"move tenant/Flip 0.5 {second.address}"), "moved 4"
        )
        time.sleep(0.2)
        self.assertEqual(second.admin_call("remove tenant/Flip"), "removed")
        self.assertEqual(first.admin_call("remove tenant/Flip"), "removed")
        self.add(first, f"do Mover mm-flip tenant/Flip {source_v2}")
        started = time.time()
        for obj in objects:
            self.assertEqual(
                request(first.port, "Flip", f"/?id={obj}", timeout=5),
                (200, "C:2"),
            )
        self.assertLess(time.time() - started, 4.0)

    def test_move_actors_carries_an_alarm_to_the_target(self):
        root, nodes = self.cluster(2, divisor=20)
        first, second = nodes
        source = self.write_source(root, "move-alarm.js", self.alarm_source("A"))
        self.add(first, f"do Alarm mm-move-alarm tenant/MoveAlarm {source}")
        self.add(second, f"do Alarm mm-move-alarm tenant/MoveAlarm {source}")
        self.assertEqual(
            request(second.port, "MoveAlarm", "/stats?id=watch"),
            (200, '{"n":0,"fired":0}'),
        )
        self.assertEqual(
            request(first.port, "MoveAlarm", "/set-alarm?id=one&ms=2500"), (200, "set")
        )
        first_id = self.node_id(root, first)
        second_id = self.node_id(root, second)
        self.assertTrue(self.wait_for_alarm_files(root, first_id))
        self.assertEqual(
            first.admin_call(f"move tenant/MoveAlarm 1.0 {second.address}"), "moved 1"
        )
        deadline = time.time() + 3
        while time.time() < deadline:
            if not self.alarm_files(root, first_id) and self.alarm_files(root, second_id):
                break
            time.sleep(0.05)
        self.assertEqual(self.alarm_files(root, first_id), [])
        self.assertTrue(self.alarm_files(root, second_id))
        fired = self.alarm_count(second, "watch", timeout=10, route="MoveAlarm")
        self.assertGreaterEqual(fired, 1, "the moved alarm did not fire on the target")

    def test_move_actors_keeps_alarm_when_target_exits_before_registering(self):
        root, nodes = self.cluster(2)
        first, second = nodes
        source = self.write_source(root, "move-alarm-drop.js", self.alarm_source("A"))
        self.add(first, f"do Alarm mm-alarm-drop tenant/AlarmDrop {source}")
        self.add(second, f"do Alarm mm-alarm-drop tenant/AlarmDrop {source}")
        self.assertEqual(
            request(first.port, "AlarmDrop", "/stats?id=watch"),
            (200, '{"n":0,"fired":0}'),
        )
        self.assertEqual(request(first.port, "AlarmDrop", "/inc?id=one"), (200, "A:1"))
        self.assertEqual(request(first.port, "AlarmDrop", "/inc?id=one"), (200, "A:2"))
        self.assertEqual(
            request(first.port, "AlarmDrop", "/set-alarm?id=one&ms=4000"), (200, "set")
        )
        first_id = self.node_id(root, first)
        self.assertTrue(self.wait_for_alarm_files(root, first_id))
        second.kill_process()
        self.assertEqual(
            first.admin_call(f"move tenant/AlarmDrop 0.5 {second.address}"), "moved 0"
        )
        fired = self.alarm_count(first, "watch", timeout=10, route="AlarmDrop")
        self.assertGreaterEqual(fired, 1, "the alarm was lost with the failed move")

    def test_move_actors_to_a_removing_member_moves_nothing(self):
        root, nodes = self.cluster(2)
        first, second = nodes
        source_a = self.write_source(root, "mover-rm-a.js", self.mover_source("A"))
        source_b = self.write_source(root, "mover-rm-b.js", self.mover_source("B"))
        objects = [f"obj{i}" for i in range(4)]
        self.add(first, f"do Mover mm-rm tenant/MoverRm {source_a}")
        self.add(second, f"do Mover mm-rm tenant/MoverRm {source_b}")
        for obj in objects:
            self.assertEqual(request(first.port, "MoverRm", f"/?id={obj}"), (200, "A:1"))
        self.assertEqual(second.admin_call("remove tenant/MoverRm"), "removed")
        self.assertEqual(
            first.admin_call(f"move tenant/MoverRm 0.5 {second.address}"), "unavailable"
        )
        first_id = self.node_id(root, first)
        second_id = self.node_id(root, second)
        records = self.leader_records(root)
        self.assertTrue(records)
        self.assertTrue(all(r.get("node") == first_id for r in records.values()))
        self.assertNotIn(second_id, [r.get("node") for r in records.values()])
        for obj in objects:
            self.assertEqual(request(first.port, "MoverRm", f"/?id={obj}"), (200, "A:2"))

    def move_load_source(self):
        return """
export class Counter {
  constructor(state) { this.state = state; }
  async fetch(request) {
    const ms = Number(new URL(request.url).searchParams.get("ms") || 0);
    if (ms) await scheduler.wait(ms);
    const n = (await this.state.storage.get("n")) ?? 0;
    await this.state.storage.put("n", n + 1);
    return new Response("ok:" + (n + 1));
  }
}
export default {
  fetch(request, env) {
    const id = new URL(request.url).searchParams.get("id") || "one";
    return env.COUNTER.get(env.COUNTER.idFromName(id)).fetch(request);
  }
};
"""

    def move_load_caller(self, objects):
        return f"""
export default {{
  async fetch(request, env) {{
    const ms = new URL(request.url).searchParams.get("ms") || "0";
    const jobs = [];
    for (let i = 0; i < {objects}; i++) {{
      jobs.push(env.DO.get(env.DO.idFromName("hot" + i)).fetch("http://do/inc?ms=" + ms));
    }}
    const results = await Promise.allSettled(jobs);
    const out = [];
    for (const r of results) {{
      if (r.status === "fulfilled") {{
        try {{ out.push(r.value.status + ":" + await r.value.text()); }}
        catch (e) {{ out.push("ERR:" + e.message); }}
      }} else {{
        out.push("ERR:" + (r.reason && r.reason.message));
      }}
    }}
    return Response.json(out);
  }}
}};
"""

    def test_move_actors_under_cpu_load_keeps_requests_and_moves_share(self):
        root, nodes = self.cluster(3)
        first, second, caller = nodes
        source = self.write_source(
            root,
            "cpu-load-counter.js",
            """
import { DurableObject } from 'cloudflare:workers';
export class Counter extends DurableObject {
  async fetch(request) {
    const until = Date.now() + 160;
    while (Date.now() < until) {}
    const n = (await this.ctx.storage.get("n")) ?? 0;
    await this.ctx.storage.put("n", n + 1);
    return new Response(String(n));
  }
}
export default {
  fetch(request, env) {
    const id = new URL(request.url).searchParams.get("id") || "one";
    return env.COUNTER.get(env.COUNTER.idFromName(id)).fetch(request);
  }
};
""",
        )
        caller_source = self.write_source(
            root,
            "cpu-load-caller.js",
            """
export default {
  async fetch(request, env) {
    const jobs = [];
    for (let i = 0; i < 16; i++) {
      jobs.push(
        env.DO.get(env.DO.idFromName("hot" + i))
          .fetch("http://do/")
          .then(async (r) => await r.text())
          .catch((e) => "ERR:" + e.message)
      );
    }
    return Response.json(await Promise.all(jobs));
  }
};
""",
        )
        self.add(first, f"do Counter cpu-load tenant/Load {source}")
        self.add(second, f"do Counter cpu-load tenant/Load {source}")
        self.add(
            caller,
            f"dobind tenant/LoadCaller {caller_source} DO tenant/Load Counter {first.address}",
        )
        # Every hot object starts on first and is already constructed. Primed on first directly:
        # the binding routes each object to its leader, and an unclaimed object spreads over the
        # holders.
        for i in range(16):
            self.assertEqual(request(first.port, "Load", f"/?id=hot{i}"), (200, "0"))

        stop = threading.Event()
        batches = []
        errors = []

        def load(index):
            while not stop.is_set():
                try:
                    status, body = request(caller.port, "LoadCaller", timeout=60)
                except Exception as e:  # noqa: BLE001
                    errors.append(f"thread {index}: {e}")
                    return
                if status != 200:
                    errors.append(f"thread {index}: HTTP {status}: {body}")
                    return
                batches.append((index, json.loads(body)))

        threads = [threading.Thread(target=load, args=(i,), daemon=True) for i in range(2)]
        for thread in threads:
            thread.start()
        # Let several Promise.all batches reach the 16 objects and queue behind the JS thread.
        time.sleep(0.8)
        started = time.time()
        answer = first.admin_call(f"move tenant/Load 0.5 {second.address}", timeout=60)
        elapsed = time.time() - started
        print(f"move under CPU load: {answer} in {elapsed:.3f}s", flush=True)
        self.assertEqual(answer, "moved 8")
        # Keep the load running after the move too.
        time.sleep(0.8)
        stop.set()
        for thread in threads:
            thread.join(timeout=60)
            self.assertFalse(thread.is_alive(), "load thread did not finish")
        self.assertEqual(errors, [])
        self.assertTrue(batches, "no batch ran")
        bad = [(i, obj, v) for i, b in batches for obj, v in enumerate(b) if v.startswith("ERR:")]
        if bad:
            raise AssertionError(
                f"request failures {bad[:10]}\nFIRST:\n{first.errors()}\nSECOND:\n{second.errors()}\nCALLER:\n{caller.errors()}"
            )

        per_thread = [[[] for _ in range(16)] for _ in threads]
        combined = [[] for _ in range(16)]
        for index, batch in batches:
            self.assertEqual(len(batch), 16, batch)
            for obj, value in enumerate(batch):
                self.assertFalse(value.startswith("ERR:"), f"object {obj}: {value}")
                n = int(value)
                per_thread[index][obj].append(n)
                combined[obj].append(n)
        for index in range(len(threads)):
            for obj in range(16):
                seen = per_thread[index][obj]
                self.assertTrue(
                    all(a < b for a, b in zip(seen, seen[1:])),
                    f"thread {index} object {obj} not increasing: {seen}",
                )
        for obj, seen in enumerate(combined):
            self.assertGreaterEqual(len(seen), 2, f"object {obj} saw too little load")
            self.assertEqual(
                sorted(seen), list(range(1, len(seen) + 1)), f"object {obj}: {seen}"
            )

        first_id = self.node_id(root, first)
        second_id = self.node_id(root, second)
        records = self.leader_records(root)
        self.assertEqual(len(records), 16)
        self.assertEqual(sum(r.get("node") == first_id for r in records.values()), 8)
        self.assertEqual(sum(r.get("node") == second_id for r in records.values()), 8)
        self.assertLess(elapsed, 60.0)

    def test_move_actors_waits_for_an_in_flight_request(self):
        root, nodes = self.cluster(3, stop_timeout_ms=300)
        first, second, caller = nodes
        source = self.write_source(root, "wait-counter.js", self.move_load_source())
        caller_source = self.write_source(
            root, "wait-caller.js", self.move_load_caller(1)
        )
        self.add(first, f"do Counter wait-ns tenant/Wait {source}")
        self.add(second, f"do Counter wait-ns tenant/Wait {source}")
        self.add(
            caller,
            f"dobind tenant/WaitCaller {caller_source} DO tenant/Wait Counter {first.address}",
        )
        # Primed on first directly, so `first` leads the object.
        self.assertEqual(request(first.port, "Wait", "/?id=hot0"), (200, "ok:1"))
        status, body = request(caller.port, "WaitCaller")
        self.assertEqual((status, json.loads(body)), (200, ["200:ok:2"]))
        result = {}

        def hold():
            result["answer"] = request(
                caller.port, "WaitCaller", "/?ms=2000", timeout=15
            )

        thread = threading.Thread(target=hold, daemon=True)
        thread.start()
        time.sleep(0.5)
        started = time.time()
        answer = first.admin_call(f"move tenant/Wait 1.0 {second.address}", timeout=20)
        elapsed = time.time() - started
        thread.join(timeout=15)
        self.assertEqual(answer, "moved 1")
        # The request already accepted on the old leader finished and committed before the
        # object moved, rather than failing or racing the transfer.
        self.assertGreater(elapsed, 1.0)
        status, body = result.get("answer", (None, "[]"))
        self.assertEqual((status, json.loads(body)), (200, ["200:ok:3"]))
        status, body = request(caller.port, "WaitCaller")
        self.assertEqual((status, json.loads(body)), (200, ["200:ok:4"]))

    def test_move_actors_moves_share_while_requests_are_in_flight(self):
        root, nodes = self.cluster(3, stop_timeout_ms=300)
        first, second, caller = nodes
        source = self.write_source(root, "load-counter.js", self.move_load_source())
        caller_source = self.write_source(
            root, "load-caller.js", self.move_load_caller(80)
        )
        self.add(first, f"do Counter load-ns tenant/Load {source}")
        self.add(second, f"do Counter load-ns tenant/Load {source}")
        self.add(
            caller,
            f"dobind tenant/LoadCaller {caller_source} DO tenant/Load Counter {first.address}",
        )
        # Primed on first directly, so `first` leads all 80 objects.
        for i in range(80):
            self.assertEqual(request(first.port, "Load", f"/?id=hot{i}"), (200, "ok:1"))
        result = {}

        def load():
            result["answer"] = request(
                caller.port, "LoadCaller", "/?ms=2000", timeout=30
            )

        thread = threading.Thread(target=load, daemon=True)
        thread.start()
        time.sleep(0.8)
        started = time.time()
        answer = first.admin_call(
            f"move tenant/Load 0.5 {second.address}", timeout=30
        )
        elapsed = time.time() - started
        thread.join(timeout=30)
        self.assertEqual(answer, "moved 40")
        self.assertGreater(elapsed, 1.0)
        status, body = result.get("answer", (None, ""))
        self.assertEqual(status, 200, body)
        items = json.loads(body)
        self.assertTrue(all(item == "200:ok:2" for item in items), items)


if __name__ == "__main__":
    unittest.main()
