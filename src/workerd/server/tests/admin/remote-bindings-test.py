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
import os
import select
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
    stopTimeoutMs = 10000,
    unsafeTimeDivisor = 4,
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
    def __init__(self, root, name, bucket):
        self.name = name
        self.port = free_port()
        self.cluster_port = free_port()
        self.address = f"127.0.0.1:{self.cluster_port}"
        self.disk = os.path.join(root, name)
        os.makedirs(self.disk)
        config = os.path.join(root, f"{name}.wd-test")
        with open(config, "w") as f:
            f.write(CONFIG.format(bucket=bucket))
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
        if self.process.poll() is None:
            self.process.kill()
            self.process.wait()

    def stop(self):
        for process in (self.admin, self.process):
            if process.poll() is None:
                process.kill()
            process.wait()
        self.stderr.close()


class RemoteBindingsTest(unittest.TestCase):
    def cluster(self, count=2):
        root = tempfile.mkdtemp(prefix="remote-bindings-")
        self.addCleanup(shutil.rmtree, root, True)
        bucket = os.path.join(root, "bucket")
        os.makedirs(bucket)
        nodes = []
        for index in range(count):
            node = Node(root, f"node{index}", bucket)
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

        # A binding to a service the target does not have is refused when it is added.
        answer = a_node.admin_call(
            f"dobind tenant/AdoBad {a_source} DO tenant/NoSuch Counter {b1_node.address}"
        )
        self.assertTrue(answer.startswith("error:"), answer)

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


if __name__ == "__main__":
    unittest.main()
